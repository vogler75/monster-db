//! One ordinary Parquet file for several uploads of a table. Only the layout on
//! this node changes. The table still knows every upload, so a repeated request,
//! a closed time range and a deletion have the same result on all nodes.
use super::{Meta, Run};
use crate::{
    columnar,
    error::{Error, Result},
    schema::{Role, Schema},
    storage::{self, Block, MERGED, Options, Segment},
    table::{Filter, Table},
};
use datafusion::arrow::{
    array::{RecordBatch, UInt32Array},
    compute::{concat_batches, take_record_batch},
    row::{RowConverter, SortField},
};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    file::metadata::KeyValue,
};
use std::{
    fs::File,
    hash::{BuildHasher, BuildHasherDefault, DefaultHasher},
    path::{Path, PathBuf},
    sync::Arc,
};

/// Stored size of the uploads in one file.
pub(crate) const MAX_BYTES: u64 = 64 << 20;
pub(crate) const MAX_UPLOADS: usize = 1024;
/// Small uploads are sorted together up to this number of rows. Larger ones stay
/// apart, so that a short time range still reads only a part of the file.
const SORT_ROWS: usize = 1 << 16;

/// Pinned files of consecutive uploads.
pub(crate) struct Merging {
    table: Table,
}
/// The same uploads in one file that is not part of the table yet.
pub(crate) struct MergedRun {
    table: String,
    run: Arc<Run>,
}
impl MergedRun {
    pub fn file(&self) -> &Block {
        &self.run.block
    }
}

/// Rows and the sum of their hashes, which does not depend on their order.
#[derive(Debug, Default, PartialEq)]
struct Tally(u64, u128);
struct Rows {
    format: RowConverter,
    tally: Tally,
}
impl Rows {
    fn new(schema: &arrow_schema::Schema) -> Result<Self> {
        let fields = schema.fields().iter();
        let fields = fields.map(|f| SortField::new(f.data_type().clone()));
        Ok(Self {
            format: RowConverter::new(fields.collect()).map_err(Error::internal)?,
            tally: Tally::default(),
        })
    }
    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let rows = self.format.convert_columns(batch.columns());
        let hasher = BuildHasherDefault::<DefaultHasher>::default();
        for row in &rows.map_err(Error::internal)? {
            let low = hasher.hash_one((0u8, row.as_ref()));
            let high = hasher.hash_one((1u8, row.as_ref()));
            let hash = u128::from(high) << 64 | u128::from(low);
            self.tally.0 += 1;
            self.tally.1 = self.tally.1.wrapping_add(hash);
        }
        Ok(())
    }
}
/// By tags and then time, like the rows of a single upload.
fn sorted(schema: &Schema, batches: &[RecordBatch]) -> Result<RecordBatch> {
    let all = concat_batches(batches[0].schema_ref(), batches).map_err(Error::internal)?;
    let order = schema.indices(Role::Tag).chain(schema.time());
    let keys = order.map(|i| all.column(i).clone()).collect::<Vec<_>>();
    let fields = keys.iter().map(|k| SortField::new(k.data_type().clone()));
    let format = RowConverter::new(fields.collect()).map_err(Error::internal)?;
    let keys = format.convert_columns(&keys).map_err(Error::internal)?;
    let mut order = (0..all.num_rows() as u32).collect::<Vec<_>>();
    order.sort_by(|&a, &b| keys.row(a as usize).cmp(&keys.row(b as usize)));
    take_record_batch(&all, &UInt32Array::from(order)).map_err(Error::internal)
}

impl Merging {
    pub fn paths(&self) -> Vec<PathBuf> {
        let runs = self.table.runs.values();
        runs.map(|r| r.block.path.clone()).collect()
    }
    /// Write all rows and read them back. The uploads cannot be recovered from
    /// the new file, so it must have the same rows before it takes their place.
    pub fn run(self, dir: &Path, step: &dyn Fn(u64, u64) -> Result<()>) -> Result<MergedRun> {
        let schema = &self.table.schema;
        let columns = (0..schema.columns.len()).collect::<Vec<_>>();
        let fields = schema.columns.iter();
        let fields = fields.map(|c| columnar::arrow_field(c, false));
        let arrow = Arc::new(arrow_schema::Schema::new(fields.collect::<Vec<_>>()));
        let uploads = self.table.runs.values().flat_map(|r| r.uploads());
        let uploads = uploads.cloned().collect::<Vec<Meta>>();
        let rows: usize = uploads.iter().map(|m| m.segment.rows).sum();
        // Writing and reading back count as one half each.
        let total = 2 * rows as u64;

        let tmp = storage::stage(dir).map_err(Error::internal)?;
        let file = tmp.as_file().try_clone().map_err(Error::internal)?;
        let props = storage::properties(schema, &Options::default()).build();
        let mut writer =
            ArrowWriter::try_new(file, arrow.clone(), Some(props)).map_err(Error::internal)?;
        let mut input = Rows::new(&arrow)?;
        for run in self.table.runs.values() {
            run.block.confirm()?;
        }
        let mut left = &uploads[..];
        while !left.is_empty() {
            let mut count = 0;
            let fits = |m: &&Meta| {
                count += m.segment.rows;
                count <= SORT_ROWS
            };
            let n = left.iter().take_while(fits).count().max(1);
            let part;
            (part, left) = left.split_at(n);
            let filter = Filter {
                start: part[0].start,
                end: part[n - 1].end,
                ..Default::default()
            };
            let mut batches = vec![];
            self.table.bulk_batches(&filter, &columns, |batch| {
                input.add(&batch)?;
                step(input.tally.0, total)?;
                batches.push(batch);
                Ok(true)
            })?;
            if batches.is_empty() {
                return Err(Error::internal("upload without rows"));
            }
            let batch = sorted(schema, &batches)?;
            writer.write(&batch).map_err(Error::internal)?;
            writer.flush().map_err(Error::internal)?;
        }
        if input.tally.0 != rows as u64 {
            return Err(Error::internal("uploads have another number of rows"));
        }
        let note = KeyValue::new(MERGED.to_owned(), "uploads-v1".to_owned());
        writer.append_key_value_metadata(note);
        writer.close().map_err(Error::internal)?;

        let mut output = Rows::new(&arrow)?;
        let copy = File::open(tmp.path()).map_err(Error::internal)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(copy).map_err(Error::internal)?;
        if reader.schema().fields() != arrow.fields() {
            return Err(Error::internal("merged file has other columns"));
        }
        let reader = reader.with_batch_size(8192).build();
        for batch in reader.map_err(Error::internal)? {
            output.add(&batch.map_err(Error::internal)?)?;
            step(rows as u64 + output.tally.0, total)?;
        }
        if output.tally != input.tally {
            return Err(Error::internal("merged file has other rows"));
        }
        let segment = Segment {
            hash: storage::digest(tmp.path())?,
            size: tmp.as_file().metadata().map_err(Error::internal)?.len(),
            rows,
            columns: columns.len(),
        };
        let path = segment.publish(tmp, dir)?;
        let block = Block::verified_block(path, segment)?;
        Ok(MergedRun {
            table: schema.id.clone(),
            run: Arc::new(Run::of(block, uploads)),
        })
    }
}
impl Table {
    /// Pin files of uploads by start and hash. Nothing if one is gone.
    pub(crate) fn merging_runs(&self, wanted: &[(i64, String)]) -> Option<Merging> {
        let mut table = Self::new((*self.schema).clone());
        table.schema = self.schema.clone();
        for (start, hash) in wanted {
            let run = self.runs.get(start)?;
            if &run.meta.segment.hash != hash {
                return None;
            }
            table.runs.insert(*start, run.clone());
        }
        Some(Merging { table })
    }
    /// Read uploads from their merged file from now on. Some can have been
    /// deleted in the meantime. False if it would not save a file.
    pub(crate) fn place_runs(&mut self, merged: &MergedRun) -> bool {
        self.schema.id == merged.table && self.move_runs(&merged.run, 2)
    }
    /// Take the merged files of a checkpoint.
    pub(crate) fn adopt_runs(&mut self, older: &Table) {
        if self.runs.ptr_eq(&older.runs) {
            return;
        }
        for run in older.runs.values().filter(|r| !r.merged.is_empty()) {
            let known = self.runs.get(&run.meta.start);
            if !known.is_some_and(|r| Arc::ptr_eq(&r.block, &run.block)) {
                self.move_runs(run, 1);
            }
        }
    }
    /// Replace all runs with nothing but uploads of this file, if there are at
    /// least `least`. Other uploads can have arrived between them.
    fn move_runs(&mut self, merged: &Run, least: usize) -> bool {
        let same = |m: &Meta| {
            let at = merged.uploads().binary_search_by_key(&m.start, |u| u.start);
            at.is_ok_and(|i| &merged.uploads()[i] == m)
        };
        let moves = |r: &Run| !Arc::ptr_eq(&r.block, &merged.block) && r.uploads().iter().all(same);
        let range = merged.meta.start..=merged.meta.end;
        let found = self.runs.range(range).map(|(_, r)| r.clone());
        let found = found.collect::<Vec<_>>();
        if found.iter().filter(|r| moves(r)).count() < least {
            return false;
        }
        let starts = self.runs.keys().copied().collect::<Vec<_>>();
        for group in found.chunk_by(|a, b| moves(a) == moves(b)) {
            if !moves(&group[0]) {
                continue;
            }
            for run in group {
                self.runs.remove(&run.meta.start);
            }
            let uploads = group.iter().flat_map(|r| r.uploads()).cloned().collect();
            let run = Run::of(merged.block.clone(), uploads);
            self.runs.insert(run.meta.start, Arc::new(run));
        }
        self.directory = self.regroup_tags(&starts);
        true
    }
}
