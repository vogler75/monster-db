//! Immutable, content-addressed Parquet segments. A manifest is the only authority
//! on which files are live. File names never contain user-supplied table names.
use crate::{
    columnar::{array, arrow_field, decode},
    error::{Error, Result},
    schema::{MAX_KEY, Schema},
    value::{Row, Value},
};
use datafusion::arrow::{
    array::{Array, ArrayRef, BinaryArray, BooleanArray, RecordBatch, UInt64Array},
    datatypes::{DataType, Field, Schema as ArrowSchema},
};
use parquet::{
    arrow::{
        ArrowWriter, ProjectionMask,
        arrow_reader::{
            ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
        },
    },
    basic::{Compression, Encoding, ZstdLevel},
    file::metadata::{KeyValue, PageIndexPolicy},
    file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Seek},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

pub(crate) const SYSTEM: usize = 3;
#[cfg(feature = "test-controls")]
pub(crate) type ParquetSource = crate::scan_stats::Source;
#[cfg(not(feature = "test-controls"))]
pub(crate) type ParquetSource = File;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Segment {
    pub hash: String,
    pub size: u64,
    pub rows: usize,
    pub columns: usize,
}
#[derive(Debug)]
pub struct Block {
    pub meta: Segment,
    pub path: PathBuf,
    metadata: OnceLock<ArrowReaderMetadata>,
    /// Part of a time slice outside the key index. Its footer is only held by
    /// the size-limited cache in [`crate::cold`].
    cold: bool,
    verified: parking_lot::Mutex<Option<SystemTime>>,
    /// Opened by size only. Its checksum has not been verified yet.
    deferred: AtomicBool,
    fault: OnceLock<Arc<OnceLock<String>>>,
}
pub struct DiskRow<'a> {
    pub key: &'a [u8],
    pub version: u64,
    pub row: Option<&'a [Value]>,
}
pub struct Options {
    pub rows: usize,
    /// Rows in one data page, or the default of the Parquet writer.
    pub page: Option<usize>,
    pub compression: Compression,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            rows: 16384,
            page: None,
            compression: Compression::ZSTD(ZstdLevel::default()),
        }
    }
}

pub fn digest(path: &Path) -> Result<String> {
    digest_file(&mut File::open(path).map_err(Error::internal)?)
}
fn digest_file(f: &mut File) -> Result<String> {
    let mut h = Sha256::new();
    let mut buf = vec![0; 128 * 1024];
    loop {
        let n = f.read(&mut buf).map_err(Error::internal)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(hex(&h.finalize()))
}
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(out, "{b:02x}").expect("writing to a string");
    }
    out
}
pub fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)
        .and_then(|f| f.sync_all())
        .map_err(Error::internal)?;
    #[cfg(not(unix))]
    let _ = dir; // File::sync_all calls FlushFileBuffers on Windows.
    Ok(())
}
pub(crate) fn stage(dir: &Path) -> std::io::Result<tempfile::NamedTempFile> {
    tempfile::Builder::new()
        .prefix(".mdb-segment-")
        .rand_bytes(12)
        .suffix(".tmp")
        .tempfile_in(dir)
}
/// Called once with the exclusive node lock, before any writer or receiver
/// exists. Only recognize files in MonsterDB's private staging namespace.
pub(crate) fn is_stage(name: &str) -> bool {
    name.strip_prefix(".mdb-segment-")
        .and_then(|s| s.strip_suffix(".tmp"))
        .is_some_and(|id| id.len() == 12 && id.bytes().all(|c| c.is_ascii_alphanumeric()))
}
pub(crate) fn is_hash(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|c| c.is_ascii_hexdigit())
}
/// Footer entry of merged uploads. They have no system columns, so this tells
/// them from files of others.
pub(crate) const MERGED: &str = "monsterdb.merged";
/// Whether this node has written the file, apart from uploads.
pub(crate) fn is_segment(path: &Path) -> bool {
    let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
        return false;
    };
    path.extension().is_some_and(|s| s == "parquet")
        && is_hash(stem)
        && digest(path).is_ok_and(|hash| hash == stem)
        && File::open(path)
            .ok()
            .and_then(|f| ParquetRecordBatchReaderBuilder::try_new(f).ok())
            .is_some_and(|b| {
                b.schema()
                    .fields()
                    .iter()
                    .take(SYSTEM)
                    .map(|c| c.name().as_str())
                    .eq(["__mdb_key", "__mdb_version", "__mdb_deleted"])
                    || b.metadata()
                        .file_metadata()
                        .key_value_metadata()
                        .is_some_and(|entries| entries.iter().any(|e| e.key == MERGED))
            })
}
impl Segment {
    pub fn path(&self, dir: &Path) -> Result<PathBuf> {
        if !is_hash(&self.hash) {
            return Err(Error::internal("invalid segment ID"));
        }
        Ok(dir.join(format!("{}.parquet", self.hash)))
    }
    pub fn verify(&self, dir: &Path) -> Result<PathBuf> {
        let path = self.path(dir)?;
        if std::fs::metadata(&path).map_err(Error::internal)?.len() != self.size
            || digest(&path)? != self.hash
        {
            return Err(Error::internal(format!(
                "segment {} failed integrity check",
                self.hash
            )));
        }
        Ok(path)
    }
    /// Only check that the file exists with the expected size. The caller must
    /// have the checksum verified later, see [`Block::defer`].
    pub(crate) fn check_size(&self, dir: &Path) -> Result<PathBuf> {
        let path = self.path(dir)?;
        let found = std::fs::metadata(&path)
            .map_err(|e| Error::internal(format!("segment {} is not readable: {e}", self.hash)))?
            .len();
        if found != self.size {
            return Err(Error::internal(format!(
                "segment {} has {found} bytes instead of {}",
                self.hash, self.size
            )));
        }
        Ok(path)
    }
    pub fn publish(&self, tmp: tempfile::NamedTempFile, dir: &Path) -> Result<PathBuf> {
        tmp.as_file().sync_all().map_err(Error::internal)?;
        let dest = self.path(dir)?;
        if digest(tmp.path())? != self.hash
            || tmp.as_file().metadata().map_err(Error::internal)?.len() != self.size
        {
            return Err(Error::internal("invalid segment data"));
        }
        if dest.exists() {
            return self.verify(dir);
        }
        let file = tmp.persist(&dest).map_err(Error::internal)?;
        file.sync_all().map_err(Error::internal)?;
        sync_dir(dir)?;
        #[cfg(feature = "test-controls")]
        crate::scan_stats::published();
        Ok(dest)
    }
}

/// Files that this process has already checksummed during a transfer. An
/// unchanged length and modification time allows reuse, as for open files.
#[derive(Default)]
pub struct Checked(parking_lot::Mutex<std::collections::HashMap<String, SystemTime>>);
impl Checked {
    fn stamp(path: &Path, size: u64) -> Option<SystemTime> {
        let file = std::fs::metadata(path).ok()?;
        (file.len() == size).then(|| file.modified().ok()).flatten()
    }
    pub fn verify(&self, part: &Segment, dir: &Path) -> Result<PathBuf> {
        let path = part.path(dir)?;
        let stamp = Self::stamp(&path, part.size);
        if stamp.is_some() && self.0.lock().get(&part.hash) == stamp.as_ref() {
            return Ok(path);
        }
        let path = part.verify(dir)?;
        if let Some(stamp) = stamp {
            self.0.lock().insert(part.hash.clone(), stamp);
        }
        Ok(path)
    }
    /// The caller has just verified and published this file.
    pub fn note(&self, part: &Segment, path: &Path) {
        if let Some(stamp) = Self::stamp(path, part.size) {
            self.0.lock().insert(part.hash.clone(), stamp);
        }
    }
    pub fn clear(&self) {
        self.0.lock().clear();
    }
}

/// Encoding of all files with rows of a table.
pub(crate) fn properties(schema: &Schema, params: &Options) -> WriterPropertiesBuilder {
    let mut props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(params.rows))
        .set_max_row_group_bytes(Some(16 << 20))
        .set_compression(params.compression)
        .set_statistics_enabled(EnabledStatistics::Page);
    // Nanoseconds are monotonic within each series. Delta coding avoids
    // allocating a dictionary for nearly-unique timestamps.
    for column in schema
        .columns
        .iter()
        .filter(|c| c.role == crate::schema::Role::Time)
    {
        let path = column.name.as_str();
        props = props
            .set_column_dictionary_enabled(path.into(), false)
            .set_column_encoding(path.into(), Encoding::DELTA_BINARY_PACKED);
    }
    // A dictionary of distinct documents can be larger than any page.
    // Keep pages independently readable for sparse document selections.
    for column in schema
        .columns
        .iter()
        .filter(|c| c.kind.document() || c.kind == crate::value::Kind::Bytes)
    {
        props = props.set_column_dictionary_enabled(column.name.as_str().into(), false);
    }
    if let Some(rows) = params.page {
        props = props.set_data_page_row_count_limit(rows);
    }
    // A sparse read still decodes the dictionary for the entire row
    // group. Keep dictionaries for repeated readings, but switch to
    // plain pages early for high-cardinality floating point fields.
    if schema.series {
        for col in &schema.columns {
            if matches!(col.kind, crate::value::Kind::F32 | crate::value::Kind::F64) {
                let path = col.name.as_str();
                props = props
                    .set_column_dictionary_page_size_limit(path.into(), 16 << 10)
                    .set_column_data_page_row_count_limit(path.into(), params.page.unwrap_or(2048));
            }
        }
    }
    props
}

/// Writes one segment. The number of rows does not have to be known up front.
pub(crate) struct SegmentWriter {
    tmp: tempfile::NamedTempFile,
    arrow: Arc<ArrowSchema>,
    writer: ArrowWriter<File>,
    pub rows: usize,
}
impl SegmentWriter {
    pub fn new(dir: &Path, schema: &Schema, params: &Options) -> Result<Self> {
        if params.rows == 0 {
            return Err(Error::internal("attempted to write empty segment"));
        }
        // A live time-series row already carries every part of its key.
        // Persist an explicit key for deletes (no remaining time or tag
        // values), and for ordinary tables. Older full-key blocks are
        // detected from their Arrow schema and remain readable.
        let mut key_field = Field::new("__mdb_key", DataType::Binary, false);
        if schema.series {
            key_field
                .metadata_mut()
                .insert("monsterdb.key", "time-tags-v1");
        }
        let mut fields = vec![
            key_field,
            Field::new("__mdb_version", DataType::UInt64, false),
            Field::new("__mdb_deleted", DataType::Boolean, false),
        ];
        fields.extend(schema.columns.iter().map(|c| arrow_field(c, true)));
        let arrow = Arc::new(ArrowSchema::new(fields));
        let props = properties(schema, params);
        let tmp = stage(dir).map_err(Error::internal)?;
        let file = tmp.as_file().try_clone().map_err(Error::internal)?;
        let writer = ArrowWriter::try_new(file, arrow.clone(), Some(props.build()))
            .map_err(Error::internal)?;
        Ok(Self {
            tmp,
            arrow,
            writer,
            rows: 0,
        })
    }
    pub fn append(&mut self, schema: &Schema, items: &[DiskRow<'_>]) -> Result<()> {
        for chunk in items.chunks(1024) {
            let mut arrays: Vec<ArrayRef> = vec![
                Arc::new(BinaryArray::from_iter_values(chunk.iter().map(|r| {
                    if schema.series && r.row.is_some() {
                        &[][..]
                    } else {
                        r.key
                    }
                }))),
                Arc::new(UInt64Array::from_iter_values(
                    chunk.iter().map(|r| r.version),
                )),
                Arc::new(BooleanArray::from_iter(
                    chunk.iter().map(|r| Some(r.row.is_none())),
                )),
            ];
            for (i, col) in schema.columns.iter().enumerate() {
                arrays.push(array(
                    col.kind,
                    chunk
                        .iter()
                        .map(|r| r.row.and_then(|v| v.get(i)).unwrap_or(&Value::Null)),
                )?);
            }
            let batch =
                RecordBatch::try_new(self.arrow.clone(), arrays).map_err(Error::internal)?;
            self.writer.write(&batch).map_err(Error::internal)?;
        }
        self.rows += items.len();
        Ok(())
    }
    /// Bytes in the file so far, without rows that are still buffered.
    pub fn size(&self) -> usize {
        self.writer.bytes_written()
    }
    /// Start a new row group with the next row.
    pub fn flush(&mut self) -> Result<()> {
        self.writer.flush().map_err(Error::internal)
    }
    /// Publish the segment, with extra entries in its footer. A segment with
    /// any belongs to time slices.
    pub fn finish(
        mut self,
        dir: &Path,
        schema: &Schema,
        extra: Vec<KeyValue>,
    ) -> Result<Arc<Block>> {
        if self.rows == 0 {
            return Err(Error::internal("attempted to write empty segment"));
        }
        let cold = !extra.is_empty();
        for entry in extra {
            self.writer.append_key_value_metadata(entry);
        }
        #[cfg(feature = "test-controls")]
        crate::faults::crash(crate::faults::FOOTER);
        let info = self.writer.close().map_err(Error::internal)?;
        if info.file_metadata().num_rows() != self.rows as i64 {
            return Err(Error::internal("Parquet row count mismatch"));
        }
        let tmp = self.tmp;
        let meta = Segment {
            hash: digest(tmp.path())?,
            size: tmp.as_file().metadata().map_err(Error::internal)?.len(),
            rows: self.rows,
            columns: schema.columns.len(),
        };
        let path = meta.publish(tmp, dir)?;
        #[cfg(feature = "test-controls")]
        crate::scan_stats::written(meta.size);
        Block::with_kind(path, meta, cold)
    }
}

impl Block {
    pub fn write(
        dir: &Path,
        schema: &Schema,
        items: &[DiskRow<'_>],
        params: &Options,
    ) -> Result<Arc<Self>> {
        Self::write_streamed(dir, schema, items.len(), params, |append| append(items))
    }

    /// Keep a single Parquet writer open while the caller merges bounded
    /// batches. In particular a large JSON column never has to be decoded
    /// into a whole segment's worth of owned rows at once.
    pub fn write_streamed(
        dir: &Path,
        schema: &Schema,
        row_count: usize,
        params: &Options,
        produce: impl FnOnce(&mut dyn FnMut(&[DiskRow<'_>]) -> Result<()>) -> Result<()>,
    ) -> Result<Arc<Self>> {
        if row_count == 0 {
            return Err(Error::internal("attempted to write empty segment"));
        }
        let mut writer = SegmentWriter::new(dir, schema, params)?;
        produce(&mut |items| writer.append(schema, items))?;
        if writer.rows != row_count {
            return Err(Error::internal("Parquet row count mismatch"));
        }
        let block = writer.finish(dir, schema, vec![])?;
        block.reader(schema)?;
        Ok(block)
    }
    pub fn open(dir: &Path, meta: Segment) -> Result<Arc<Self>> {
        let path = meta.verify(dir)?;
        Self::verified_block(path, meta)
    }
    pub(crate) fn verified_block(path: PathBuf, meta: Segment) -> Result<Arc<Self>> {
        Self::with_kind(path, meta, false)
    }
    /// A verified file of a time slice that is not in the key index.
    pub(crate) fn cold_block(path: PathBuf, meta: Segment) -> Result<Arc<Self>> {
        Self::with_kind(path, meta, true)
    }
    fn with_kind(path: PathBuf, meta: Segment, cold: bool) -> Result<Arc<Self>> {
        let stamp = std::fs::metadata(&path)
            .map_err(Error::internal)?
            .modified()
            .ok();
        Ok(Arc::new(Self {
            meta,
            path,
            metadata: OnceLock::new(),
            cold,
            verified: parking_lot::Mutex::new(stamp),
            deferred: AtomicBool::new(false),
            fault: OnceLock::new(),
        }))
    }
    pub(crate) fn protect(&self, fault: &Arc<OnceLock<String>>) {
        self.fault.get_or_init(|| fault.clone());
    }
    /// Modification time of the verified file.
    pub(crate) fn modified(&self) -> Option<std::time::SystemTime> {
        *self.verified.lock()
    }
    // Verify a changed file before using the cached footer. A background
    // sweep also checks files whose size and timestamps have not changed.
    // Report failure to this replica, including for queries pinned to an
    // older generation. Never fall back to another generation in a query.
    pub(crate) fn checked_file(&self, sweep: bool) -> Result<File> {
        let check = || -> Result<File> {
            let mut file = File::open(&self.path).map_err(Error::internal)?;
            let metadata = file.metadata().map_err(Error::internal)?;
            let stamp = metadata.modified().ok();
            if metadata.len() != self.meta.size {
                return Err(Error::internal("segment length changed"));
            }
            if sweep || stamp.is_none() || stamp != *self.verified.lock() {
                if digest_file(&mut file)? != self.meta.hash {
                    return Err(Error::internal("segment checksum mismatch"));
                }
                file.rewind().map_err(Error::internal)?;
                *self.verified.lock() = stamp;
                self.deferred.store(false, Ordering::Release);
            }
            Ok(file)
        };
        check().inspect_err(|error| {
            if let Some(fault)=self.fault.get() {
                let _ = fault.set(self.meta.hash.clone());
                tracing::error!(segment=%self.meta.hash, %error, "published Parquet segment failed integrity check");
            }
        })
    }
    // Native blocks populate the footer cache when written or indexed on load.
    pub(crate) fn time_bounds(&self, schema: &Schema) -> Option<(i64, i64)> {
        let column = SYSTEM + schema.time()?;
        let metadata = self.metadata.get()?.metadata();
        let mut min = i64::MAX;
        let mut max = i64::MIN;
        for group in metadata.row_groups() {
            let stats = group.columns().get(column)?.statistics()?;
            if stats.null_count_opt() == Some(group.num_rows() as u64) {
                continue;
            }
            let parquet::file::statistics::Statistics::Int64(values) = stats else {
                return None;
            };
            min = min.min(*values.min_opt()?);
            max = max.max(*values.max_opt()?);
        }
        (min <= max).then_some((min, max))
    }

    pub(crate) fn scrub(&self) -> Result<()> {
        self.checked_file(true).map(drop)
    }
    /// The checksum of this file still has to be verified.
    pub(crate) fn defer(&self) {
        self.deferred.store(true, Ordering::Release);
    }
    pub(crate) fn deferred(&self) -> bool {
        self.deferred.load(Ordering::Acquire)
    }
    /// Verify a deferred checksum now. Call this before deriving another file
    /// from this one, which would give damaged values a valid checksum.
    pub(crate) fn confirm(&self) -> Result<()> {
        if self.deferred() {
            self.scrub()?;
        }
        Ok(())
    }
    #[cfg(feature = "test-controls")]
    pub fn group_count(&self) -> usize {
        self.metadata
            .get()
            .map_or(0, |m| m.metadata().num_row_groups())
    }
    pub(crate) fn reader(
        &self,
        schema: &Schema,
    ) -> Result<ParquetRecordBatchReaderBuilder<ParquetSource>> {
        let file = self.checked_file(false)?;
        #[cfg(feature = "test-controls")]
        let file = crate::scan_stats::Source(file, schema.series);
        if self.cold {
            let footer = crate::cold::footer(self, &file, 0)?;
            return self.checked_reader(schema, file, footer.arrow.clone());
        }
        // A segment is immutable, including its footer. Cache validated Arrow
        // metadata and page offsets while readers keep their own handles.
        if self.metadata.get().is_none() {
            let options =
                ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Optional);
            let meta = ArrowReaderMetadata::load(&file, options).map_err(Error::internal)?;
            let _ = self.metadata.set(meta);
        }
        let metadata = self.metadata.get().expect("metadata initialized").clone();
        self.checked_reader(schema, file, metadata)
    }
    fn checked_reader(
        &self,
        schema: &Schema,
        file: ParquetSource,
        metadata: ArrowReaderMetadata,
    ) -> Result<ParquetRecordBatchReaderBuilder<ParquetSource>> {
        let b = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata);
        if b.metadata().file_metadata().num_rows() != self.meta.rows as i64
            || self.meta.rows == 0
            || self.meta.columns > schema.columns.len()
            || b.schema().fields().len() != SYSTEM + self.meta.columns
        {
            return Err(Error::internal("segment dimensions do not match manifest"));
        }
        for (f, c) in b.schema().fields().iter().skip(SYSTEM).zip(&schema.columns) {
            if f.name() != &c.name || f.data_type() != &c.kind.arrow() {
                return Err(Error::internal(format!(
                    "incompatible Parquet column {}",
                    c.name
                )));
            }
        }
        Ok(b)
    }
    /// Rebuild the key index without reading payload columns.
    pub fn index(
        &self,
        schema: &Schema,
        mut add: impl FnMut(Vec<u8>, u64, bool, usize) -> Result<()>,
    ) -> Result<()> {
        let b = self.reader(schema)?;
        let compact_key = match b
            .schema()
            .field(0)
            .metadata()
            .get("monsterdb.key")
            .map(String::as_str)
        {
            None => false,
            Some("time-tags-v1") if schema.series => true,
            _ => return Err(Error::internal("unknown Parquet key format")),
        };
        let mut source = Vec::new();
        if compact_key {
            source.extend(
                schema
                    .primary
                    .iter()
                    .copied()
                    .filter(|&i| i < self.meta.columns),
            );
            source.sort_unstable();
        }
        let mask = ProjectionMask::roots(
            b.parquet_schema(),
            (0..SYSTEM).chain(source.iter().map(|i| SYSTEM + i)),
        );
        let mut key_row = vec![Value::Null; schema.columns.len()];
        let mut pos = 0;
        for batch in b.with_projection(mask).build().map_err(Error::internal)? {
            let batch = batch.map_err(Error::internal)?;
            let invalid = || Error::internal("invalid segment system columns");
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(invalid)?;
            let versions = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(invalid)?;
            let deleted = batch
                .column(2)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(invalid)?;
            if keys.null_count() + versions.null_count() + deleted.null_count() != 0 {
                return Err(invalid());
            }
            let mut columns = source
                .iter()
                .enumerate()
                .map(|(k, &i)| {
                    decode(schema.columns[i].kind, batch.column(SYSTEM + k)).map(|v| (i, v))
                })
                .collect::<Result<Vec<_>>>()?;
            for i in 0..batch.num_rows() {
                let raw = keys.value(i);
                let key = if compact_key && !deleted.value(i) {
                    if !raw.is_empty() {
                        return Err(invalid());
                    }
                    for (col, values) in &mut columns {
                        key_row[*col] = std::mem::take(&mut values[i]);
                    }
                    schema.key(&key_row)?.bytes
                } else {
                    if raw.is_empty() || raw.len() > MAX_KEY {
                        return Err(invalid());
                    }
                    raw.to_vec()
                };
                add(key, versions.value(i), deleted.value(i), pos)?;
                pos += 1;
            }
        }
        if pos != self.meta.rows {
            return Err(Error::internal("incomplete segment index"));
        }
        Ok(())
    }
    /// Offsets are already resolved by the immutable key index. The mask skips
    /// overwritten rows *before* evaluating predicates on their current values.
    pub fn read(&self, schema: &Schema, offsets: &[usize], columns: &[usize]) -> Result<Vec<Row>> {
        if offsets.is_empty() {
            return Ok(vec![]);
        }
        if offsets.windows(2).any(|p| p[0] >= p[1]) || offsets[offsets.len() - 1] >= self.meta.rows
        {
            return Err(Error::internal("invalid segment row selection"));
        }
        let mut project: Vec<_> = columns
            .iter()
            .copied()
            .filter(|&i| i < self.meta.columns)
            .collect();
        project.sort_unstable();
        project.dedup();
        let mut out = vec![vec![Value::Null; columns.len()]; offsets.len()];
        if project.is_empty() {
            return Ok(out);
        }
        let b = self.reader(schema)?;
        let mask = ProjectionMask::roots(b.parquet_schema(), project.iter().map(|i| i + SYSTEM));
        #[cfg(feature = "test-controls")]
        if crate::scan_stats::recording(schema.series) {
            crate::scan_stats::project(
                self,
                offsets,
                project.iter().map(|&i| schema.columns[i].name.clone()),
                b.metadata()
                    .row_groups()
                    .iter()
                    .map(|g| g.num_rows() as usize),
            );
        }
        let selection = RowSelection::from_consecutive_ranges(
            offsets.iter().map(|i| *i..*i + 1),
            self.meta.rows,
        );
        let reader = b
            .with_projection(mask)
            .with_row_selection(selection)
            .build()
            .map_err(Error::internal)?;
        let mut start = 0;
        for batch in reader {
            let batch = batch.map_err(Error::internal)?;
            if start + batch.num_rows() > out.len() {
                return Err(Error::internal("too many rows in selection"));
            }
            for (j, &i) in columns.iter().enumerate() {
                if let Ok(k) = project.binary_search(&i) {
                    for (dst, v) in out[start..]
                        .iter_mut()
                        .zip(decode(schema.columns[i].kind, batch.column(k))?)
                    {
                        dst[j] = v
                    }
                }
            }
            start += batch.num_rows();
        }
        if start != out.len() {
            return Err(Error::internal("incomplete segment selection"));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        schema::{Column, Role},
        value::Kind,
    };
    #[test]
    fn parquet_projection_and_integrity() {
        let dir = tempfile::tempdir().unwrap();
        let schema = Schema::new(
            "log",
            false,
            vec![
                Column::new("pk", Kind::Text, Role::Attribute),
                Column::new("doc", Kind::Jsonb, Role::Attribute),
                Column::new("raw", Kind::Json, Role::Attribute),
                Column::new("temp", Kind::F64, Role::Attribute),
            ],
            vec![0],
        )
        .unwrap();
        let row = vec![
            Value::Text("x".into()),
            Kind::Jsonb.parse(r#"{"v":9007199254740993}"#).unwrap(),
            Kind::Json.parse(" { \"k\": 1 } ").unwrap(),
            Value::Float(21.),
        ];
        let f = Block::write(
            dir.path(),
            &schema,
            &[
                DiskRow {
                    key: b"x",
                    version: 2,
                    row: Some(&row),
                },
                DiskRow {
                    key: b"y",
                    version: 3,
                    row: None,
                },
            ],
            &Options::default(),
        )
        .unwrap();
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let raw = SerializedFileReader::new(File::open(&f.path).unwrap()).unwrap();
        for col in [4, 5] {
            assert!(matches!(
                raw.metadata()
                    .file_metadata()
                    .schema_descr()
                    .column(col)
                    .logical_type_ref(),
                Some(parquet::basic::LogicalType::Json)
            ));
        }
        assert_eq!(
            f.read(&schema, &[0], &[3, 0]).unwrap(),
            vec![vec![row[3].clone(), row[0].clone()]]
        );
        assert_eq!(f.read(&schema, &[0], &[0, 1, 2, 3]).unwrap(), vec![row]);
        let mut idx = vec![];
        f.index(&schema, |k, v, d, i| {
            idx.push((k, v, d, i));
            Ok(())
        })
        .unwrap();
        assert_eq!(idx[1], (b"y".to_vec(), 3, true, 1));
        drop(raw);
        std::fs::write(&f.path, b"bad").unwrap();
        assert!(f.meta.verify(dir.path()).is_err());
    }
}
