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
    arrow::{
        ArrowWriter,
        arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder},
        arrow_writer::{ArrowColumnChunk, ArrowRowGroupWriterFactory, compute_leaves},
    },
    file::metadata::KeyValue,
};
use rayon::prelude::*;
use std::{
    fs::File,
    hash::{BuildHasher, BuildHasherDefault, DefaultHasher},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

pub(crate) const MAX_UPLOADS: usize = 1024;
/// Small uploads are sorted together up to this number of rows. Larger ones stay
/// apart, so that a short time range still reads only a part of the file.
const SORT_ROWS: usize = 1 << 16;
/// A row group ends earlier if its values need more memory than this.
const GROUP_BYTES: usize = 16 << 20;
/// Uploads that are processed at the same time. Most of the processor remains
/// available for queries and writes, and a few uploads fit into memory.
const MAX_THREADS: usize = 4;
fn threads() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    (cores / 4).clamp(1, MAX_THREADS)
}

/// Told about finished rows and their total. An error ends the work.
type Step<'a> = dyn Fn(u64, u64) -> Result<()> + Sync + 'a;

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
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Tally(u64, u128);
impl std::iter::Sum for Tally {
    fn sum<I: Iterator<Item = Self>>(all: I) -> Self {
        all.fold(Self::default(), |a, b| {
            Self(a.0 + b.0, a.1.wrapping_add(b.1))
        })
    }
}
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
            self.tally.0 += 1;
            let hash = hasher.hash_one(row.as_ref());
            self.tally.1 = self.tally.1.wrapping_add(hash.into());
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
    if keys.iter().is_sorted() {
        return Ok(all);
    }
    let mut order = (0..all.num_rows() as u32).collect::<Vec<_>>();
    order.sort_by(|&a, &b| keys.row(a as usize).cmp(&keys.row(b as usize)));
    take_record_batch(&all, &UInt32Array::from(order)).map_err(Error::internal)
}

/// Uploads that share row groups, encoded for the new file.
struct Part {
    tally: Tally,
    groups: Vec<Vec<ArrowColumnChunk>>,
}
/// Row groups like those of the other files of a table.
fn encoded(
    format: &ArrowRowGroupWriterFactory,
    all: &RecordBatch,
) -> Result<Vec<Vec<ArrowColumnChunk>>> {
    let bytes = all.get_array_memory_size() / all.num_rows().max(1);
    let most = (GROUP_BYTES / bytes.max(1)).clamp(1, Options::default().rows);
    let mut groups = vec![];
    for start in (0..all.num_rows()).step_by(most) {
        let batch = all.slice(start, most.min(all.num_rows() - start));
        let writers = format.create_column_writers(groups.len());
        let mut writers = writers.map_err(Error::internal)?;
        let mut next = writers.iter_mut();
        for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            for leaf in compute_leaves(field, column).map_err(Error::internal)? {
                let writer = next.next();
                let writer = writer.ok_or_else(|| Error::internal("missing column writer"))?;
                writer.write(&leaf).map_err(Error::internal)?;
            }
        }
        let chunks = writers
            .into_iter()
            .map(|w| w.close().map_err(Error::internal));
        groups.push(chunks.collect::<Result<_>>()?);
    }
    Ok(groups)
}

impl Merging {
    pub fn paths(&self) -> Vec<PathBuf> {
        let runs = self.table.runs.values();
        runs.map(|r| r.block.path.clone()).collect()
    }
    /// Write all rows and read them back. The uploads cannot be recovered from
    /// the new file, so it must have the same rows before it takes their place.
    pub fn run(self, dir: &Path, step: &Step) -> Result<MergedRun> {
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

        let done = AtomicU64::new(0);
        let step = |rows: usize| {
            let rows = rows as u64;
            step(done.fetch_add(rows, Ordering::AcqRel) + rows, total)
        };
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads())
            .thread_name(|i| format!("merge-{i}"))
            .build()
            .map_err(Error::internal)?;

        let tmp = storage::stage(dir).map_err(Error::internal)?;
        let file = tmp.as_file().try_clone().map_err(Error::internal)?;
        let props = storage::properties(schema, &Options::default()).build();
        let writer =
            ArrowWriter::try_new(file, arrow.clone(), Some(props)).map_err(Error::internal)?;
        // Encoded beside each other, written in the order of the uploads.
        let (mut writer, format) = writer.into_serialized_writer().map_err(Error::internal)?;
        for run in self.table.runs.values() {
            run.block.confirm()?;
        }
        let mut parts = vec![];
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
            parts.push(part);
        }
        let read = |part: &&[Meta]| -> Result<Part> {
            let filter = Filter {
                start: part[0].start,
                end: part[part.len() - 1].end,
                ..Default::default()
            };
            let mut input = Rows::new(&arrow)?;
            let mut batches = vec![];
            self.table.bulk_batches(&filter, &columns, |batch| {
                input.add(&batch)?;
                step(batch.num_rows())?;
                batches.push(batch);
                Ok(true)
            })?;
            if batches.is_empty() {
                return Err(Error::internal("upload without rows"));
            }
            let all = sorted(schema, &batches)?;
            drop(batches);
            Ok(Part {
                tally: input.tally,
                groups: encoded(&format, &all)?,
            })
        };
        let mut input = vec![];
        for parts in parts.chunks(pool.current_num_threads()) {
            let parts = pool.install(|| parts.par_iter().map(read).collect::<Result<Vec<_>>>())?;
            for part in parts {
                input.push(part.tally);
                for columns in part.groups {
                    let mut group = writer.next_row_group().map_err(Error::internal)?;
                    for column in columns {
                        let added = column.append_to_row_group(&mut group);
                        added.map_err(Error::internal)?;
                    }
                    group.close().map_err(Error::internal)?;
                }
            }
        }
        let input = input.into_iter().sum::<Tally>();
        if input.0 != rows as u64 {
            return Err(Error::internal("uploads have another number of rows"));
        }
        let note = KeyValue::new(MERGED.to_owned(), "uploads-v1".to_owned());
        writer.append_key_value_metadata(note);
        writer.close().map_err(Error::internal)?;

        let open = || File::open(tmp.path()).map_err(Error::internal);
        let footer = ArrowReaderMetadata::load(&open()?, Default::default());
        let footer = footer.map_err(Error::internal)?;
        if footer.schema().fields() != arrow.fields() {
            return Err(Error::internal("merged file has other columns"));
        }
        let check = |groups: &[usize]| -> Result<Tally> {
            let mut output = Rows::new(&arrow)?;
            let reader =
                ParquetRecordBatchReaderBuilder::new_with_metadata(open()?, footer.clone())
                    .with_row_groups(groups.to_vec())
                    .with_batch_size(8192)
                    .build();
            for batch in reader.map_err(Error::internal)? {
                let batch = batch.map_err(Error::internal)?;
                output.add(&batch)?;
                step(batch.num_rows())?;
            }
            Ok(output.tally)
        };
        let groups = (0..footer.metadata().num_row_groups()).collect::<Vec<_>>();
        let output = pool.install(|| {
            let parts = groups.par_chunks(16).map(check);
            parts.collect::<Result<Vec<_>>>()
        })?;
        if output.into_iter().sum::<Tally>() != input {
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
