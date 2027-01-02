//! Time slices of live series whose keys are no longer in memory.
//!
//! A slice holds the complete content of one time range of a table at one log
//! index, as Parquet files ordered by key that do not overlap. The key index of
//! the partition only keeps what was written to the range afterwards. Each file
//! describes its series in its footer, so the segment hash also protects that
//! summary and snapshots and backups carry it along. Which ranges are cold is a
//! local choice of each node and never part of the replicated state.
use crate::{
    columnar::decode,
    error::{Error, Result},
    schema::{DAY, Schema, signed, unsigned_time},
    storage::{Block, DiskRow, Options, ParquetSource, SYSTEM, Segment, SegmentWriter},
    table::Filter,
    value::{Row, Value},
};
use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD as BASE};
use datafusion::arrow::array::{
    Array, BinaryArray, BooleanArray, RecordBatch, TimestampNanosecondArray, UInt64Array,
};
use parking_lot::Mutex;
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{
            ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, RowSelection,
        },
    },
    file::metadata::{KeyValue, PageIndexPolicy},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock},
};

const SUMMARY: &str = "monsterdb.slice";
const MINUTE: i64 = 60_000_000_000;
/// The summary has the time of every row at a multiple of this position.
const STEP: usize = if cfg!(test) { 8 } else { 1024 };
/// A lookup decodes at least one page of each column.
const PAGE_ROWS: usize = 2048;
const GROUP_ROWS: usize = 128 * 1024;
/// Large documents reach this size first. A transfer repeats at most one file.
const FILE_BYTES: usize = 256 << 20;
/// Rows in one file of a slice. More would cost too much memory for its footer.
/// Small rows need this many to fill a file that is worth opening.
const FILE_ROWS: usize = if cfg!(test) { 64 } else { 1 << 25 };

#[cfg(test)]
mod tests;

/// One file of a slice in the manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct File {
    pub segment: Segment,
    /// The first key, so that a lookup opens only the file it needs.
    first: Vec<u8>,
    /// Set if the file also has other days. An older version rejects a manifest
    /// with this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    section: Option<Section>,
}
/// One of several slices in the same file, in whole row groups.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Section {
    index: u32,
    rows: u64,
    bytes: u64,
}
impl File {
    pub fn joined(&self) -> bool {
        self.section.is_some()
    }
    /// Rows and bytes of this slice, without other days in the file.
    pub fn rows(&self) -> u64 {
        let all = self.segment.rows as u64;
        self.section.as_ref().map_or(all, |s| s.rows)
    }
    pub fn bytes(&self) -> u64 {
        self.section.as_ref().map_or(self.segment.size, |s| s.bytes)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meta {
    /// Inclusive nanosecond bounds within one UTC day.
    pub start: i64,
    pub end: i64,
    /// The slice contains every change of its range up to this log index.
    pub height: u64,
    /// Rows including tombstones, and those that are not deleted.
    pub rows: u64,
    pub live: u64,
    pub files: Vec<File>,
}
/// The cold part of one day in the manifest.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Day {
    /// Rows of the whole day that are not deleted, including indexed ones.
    pub live: u64,
    pub slices: Vec<Meta>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Summary {
    series: Vec<Series>,
    /// Minute, rows and live rows of the whole slice. Only in its last file.
    minutes: Vec<(i64, u32, u32)>,
    /// Log index of the slice. It also keeps the hashes of two attempts apart.
    height: u64,
}
#[derive(Debug, Serialize, Deserialize)]
struct Series {
    /// The key without its time.
    prefix: Vec<u8>,
    rows: u32,
    deleted: u32,
    /// Times of the rows 0, STEP, 2 * STEP and so on, then of the last row.
    times: Vec<i64>,
}
impl Series {
    /// Positions that include all rows within the bounds, and up to one step
    /// more at either end.
    fn span(&self, start: i64, end: i64) -> Range<usize> {
        let rows = self.rows as usize;
        let Some((last, marks)) = self.times.split_last() else {
            return 0..0;
        };
        if *last < start || self.times[0] > end {
            return 0..0;
        }
        let p = marks.partition_point(|t| *t < start);
        let low = if marks.get(p) == Some(&start) {
            p
        } else {
            p.saturating_sub(1)
        };
        let high = marks.partition_point(|t| *t <= end);
        low * STEP..(high * STEP).min(rows)
    }
}

/// Decoded footer of one file.
pub(crate) struct Footer {
    pub arrow: ArrowReaderMetadata,
    summary: Summary,
    /// Position of the first row of each series in the file.
    offsets: Vec<usize>,
}
impl Footer {
    /// The summary is in key order. An exact series can continue in
    /// another file, but has at most one entry in this footer.
    fn candidates(&self, exact: Option<&[u8]>) -> Range<usize> {
        let all = &self.summary.series;
        match exact {
            None => 0..all.len(),
            Some(prefix) => match all.binary_search_by(|s| s.prefix.as_slice().cmp(prefix)) {
                Ok(i) => i..i + 1,
                Err(_) => 0..0,
            },
        }
    }
}
struct Cached {
    /// One for each slice in the file.
    footers: Vec<Arc<Footer>>,
    bytes: usize,
    used: u64,
}
struct Cache {
    files: HashMap<String, Cached>,
    bytes: usize,
    clock: u64,
    capacity: usize,
}
static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(|| {
    Mutex::new(Cache {
        files: HashMap::new(),
        bytes: 0,
        clock: 0,
        capacity: 64 << 20,
    })
});
/// Bound the memory for footers and summaries of cold files of this process.
pub(crate) fn set_cache(bytes: usize) {
    CACHE.lock().capacity = bytes;
}
#[cfg(test)]
pub(crate) fn clear_cache() {
    let mut c = CACHE.lock();
    c.files.clear();
    c.bytes = 0;
}
/// The footer for one of the slices in a file.
pub(crate) fn footer(block: &Block, file: &ParquetSource, section: usize) -> Result<Arc<Footer>> {
    let pick = |footers: &[Arc<Footer>]| {
        let found = footers.get(section).cloned();
        found.ok_or_else(|| Error::internal("missing time slice in its file"))
    };
    {
        let mut c = CACHE.lock();
        c.clock += 1;
        let now = c.clock;
        if let Some(hit) = c.files.get_mut(&block.meta.hash) {
            hit.used = now;
            return pick(&hit.footers);
        }
    }
    let options = || ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Optional);
    let raw = ArrowReaderMetadata::load(file, options()).map_err(Error::internal)?;
    let mut entries = raw
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .cloned()
        .unwrap_or_default();
    let mut texts = BTreeMap::new();
    entries.retain_mut(|e| {
        let index = match e.key.strip_prefix(SUMMARY) {
            Some("") => Some(0),
            Some(rest) => rest.strip_prefix('.').and_then(|n| n.parse::<usize>().ok()),
            None => None,
        };
        if let Some(i) = index {
            texts.insert(i, e.value.take().unwrap_or_default());
        }
        index.is_none()
    });
    if texts.is_empty() || texts.keys().ne(&(0..texts.len()).collect::<Vec<_>>()) {
        return Err(Error::internal("time slice without a summary"));
    }
    let mut rows = 0;
    let mut bytes = 0;
    let mut sections = Vec::with_capacity(texts.len());
    for text in texts.into_values() {
        let data = BASE.decode(&text).map_err(Error::internal)?;
        let summary: Summary = rmp_serde::from_slice(&data).map_err(Error::internal)?;
        let mut offsets = Vec::with_capacity(summary.series.len());
        for s in &summary.series {
            if s.times.len() != (s.rows as usize).div_ceil(STEP) + 1
                || !s.times.is_sorted()
                || s.deleted > s.rows
            {
                return Err(Error::internal("invalid time slice summary"));
            }
            offsets.push(rows);
            rows += s.rows as usize;
            bytes += s.prefix.len() + s.times.len() * 8 + 80;
        }
        if !summary.series.is_sorted_by(|a, b| a.prefix < b.prefix) {
            return Err(Error::internal("invalid time slice summary"));
        }
        bytes += summary.minutes.len() * 16;
        sections.push((summary, offsets));
    }
    if rows != block.meta.rows {
        return Err(Error::internal("time slice summary does not match"));
    }
    // Keep the decoded form only. The text can be as large as everything else.
    let slim = Arc::unwrap_or_clone(raw.metadata().clone())
        .into_builder()
        .set_key_value_metadata(Some(entries))
        .build();
    bytes += slim.memory_size();
    let arrow = ArrowReaderMetadata::try_new(Arc::new(slim), options()).map_err(Error::internal)?;
    let footers = sections
        .into_iter()
        .map(|(summary, offsets)| {
            Arc::new(Footer {
                arrow: arrow.clone(),
                summary,
                offsets,
            })
        })
        .collect::<Vec<_>>();
    let footer = pick(&footers)?;
    let mut c = CACHE.lock();
    if bytes <= c.capacity && !c.files.contains_key(&block.meta.hash) {
        while c.bytes + bytes > c.capacity {
            let oldest = c.files.iter().min_by_key(|(_, f)| f.used);
            let Some(key) = oldest.map(|(k, _)| k.clone()) else {
                break;
            };
            c.bytes -= c.files.remove(&key).map_or(0, |f| f.bytes);
        }
        c.bytes += bytes;
        let used = c.clock;
        c.files.insert(
            block.meta.hash.clone(),
            Cached {
                footers,
                bytes,
                used,
            },
        );
    }
    Ok(footer)
}

/// One stored row, or a tombstone with an empty row.
#[derive(Debug)]
pub(crate) struct Stored {
    pub key: Vec<u8>,
    pub version: u64,
    pub deleted: bool,
    pub row: Row,
}
/// Where a key is stored, by file and position.
pub(crate) struct Found {
    pub block: Arc<Block>,
    pub offset: usize,
    pub version: u64,
    pub deleted: bool,
}

/// Selected rows of one file with their system columns.
struct Reader<'a> {
    footer: Arc<Footer>,
    schema: &'a Schema,
    cols: &'a [usize],
    project: Vec<usize>,
    /// Ascending positions and their series, without overlaps.
    spans: Vec<(Range<usize>, usize)>,
    inner: ParquetRecordBatchReader,
    span: usize,
    used: usize,
}
#[derive(Default)]
struct Batch {
    series: Vec<usize>,
    offsets: Vec<usize>,
    times: Vec<i64>,
    versions: Vec<u64>,
    deleted: Vec<bool>,
    rows: Vec<Row>,
}
impl<'a> Reader<'a> {
    fn open(
        block: &Block,
        schema: &'a Schema,
        footer: Arc<Footer>,
        spans: Vec<(Range<usize>, usize)>,
        cols: &'a [usize],
        batch: usize,
    ) -> Result<Self> {
        let time = schema
            .time()
            .ok_or_else(|| Error::internal("missing time"))?;
        let mut project = cols
            .iter()
            .copied()
            .chain([time])
            .filter(|&i| i < block.meta.columns)
            .collect::<Vec<_>>();
        project.sort_unstable();
        project.dedup();
        let b = block.reader(schema)?;
        let mask = ProjectionMask::roots(
            b.parquet_schema(),
            (0..SYSTEM).chain(project.iter().map(|i| i + SYSTEM)),
        );
        #[cfg(feature = "test-controls")]
        if crate::scan_stats::recording(true) {
            let offsets = spans
                .iter()
                .flat_map(|(r, _)| r.clone())
                .collect::<Vec<_>>();
            crate::scan_stats::project(
                block,
                &offsets,
                project.iter().map(|&i| schema.columns[i].name.clone()),
                b.metadata()
                    .row_groups()
                    .iter()
                    .map(|g| g.num_rows() as usize),
            );
        }
        let mut b = b.with_projection(mask).with_batch_size(batch.max(1));
        let wanted = spans.iter().map(|(r, _)| r.len()).sum::<usize>();
        if wanted < block.meta.rows {
            b = b.with_row_selection(RowSelection::from_consecutive_ranges(
                spans.iter().map(|(r, _)| r.clone()),
                block.meta.rows,
            ));
        }
        Ok(Self {
            footer,
            schema,
            cols,
            project,
            spans,
            inner: b.build().map_err(Error::internal)?,
            span: 0,
            used: 0,
        })
    }
    /// The next rows that pass, given their series, time and deletion. A batch
    /// can be empty before the end.
    fn next(&mut self, mut keep: impl FnMut(usize, i64, bool) -> bool) -> Result<Option<Batch>> {
        let Some(batch) = self.inner.next() else {
            if self.span != self.spans.len() {
                return Err(Error::internal("incomplete time slice"));
            }
            return Ok(None);
        };
        let batch: RecordBatch = batch.map_err(Error::internal)?;
        let invalid = || Error::internal("invalid time slice columns");
        let column = |i: usize| batch.column(i).as_any();
        let keys = column(0).downcast_ref::<BinaryArray>();
        let versions = column(1).downcast_ref::<UInt64Array>();
        let deleted = column(2).downcast_ref::<BooleanArray>();
        let (Some(keys), Some(versions), Some(deleted)) = (keys, versions, deleted) else {
            return Err(invalid());
        };
        let time = self.schema.time().ok_or_else(invalid)?;
        let at = self.project.binary_search(&time).map_err(|_| invalid())?;
        let times = column(SYSTEM + at)
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(invalid)?;
        let mut out = Batch::default();
        let mut picked = vec![];
        for i in 0..batch.num_rows() {
            let (span, series) = self.spans.get(self.span).ok_or_else(invalid)?;
            let offset = span.start + self.used;
            self.used += 1;
            if self.used == span.len() {
                self.span += 1;
                self.used = 0;
            }
            let gone = deleted.value(i);
            let ts = if gone {
                unsigned_time(keys.value(i)).ok_or_else(invalid)?
            } else if times.is_null(i) {
                return Err(invalid());
            } else {
                times.value(i)
            };
            if keep(*series, ts, gone) {
                picked.push(i);
                out.series.push(*series);
                out.offsets.push(offset);
                out.times.push(ts);
                out.versions.push(versions.value(i));
                out.deleted.push(gone);
            }
        }
        if picked.is_empty() || self.cols.is_empty() {
            out.rows = vec![vec![]; picked.len()];
            return Ok(Some(out));
        }
        let mut values = self
            .cols
            .iter()
            .map(|c| {
                let Ok(at) = self.project.binary_search(c) else {
                    return Ok(None);
                };
                decode(self.schema.columns[*c].kind, batch.column(SYSTEM + at)).map(Some)
            })
            .collect::<Result<Vec<_>>>()?;
        out.rows = picked
            .iter()
            .zip(&out.deleted)
            .map(|(&i, &gone)| {
                if gone {
                    return vec![];
                }
                values
                    .iter_mut()
                    .map(|v| {
                        v.as_mut()
                            .map_or(Value::Null, |v| std::mem::take(&mut v[i]))
                    })
                    .collect()
            })
            .collect();
        Ok(Some(out))
    }
}

/// Times of a series that have changed since the slice was written.
pub(crate) type Hidden<'a> = dyn Fn(&[u8]) -> Vec<i64> + 'a;
/// First time, last time and number of consecutive rows of one series.
pub(crate) type Step = (i64, i64, usize);

#[derive(Debug)]
pub(crate) struct Slice {
    pub meta: Meta,
    pub blocks: Vec<Arc<Block>>,
    /// Upper bound including tombstones. A fresh slice can end partway
    /// through its final minute even though it owns the whole minute.
    pub latest: i64,
    /// Rows before this time have been deleted, although the files have them.
    pub from: i64,
}
impl Slice {
    /// The same files without the rows before a time.
    pub fn cut(&self, before: i64) -> Self {
        Self {
            meta: self.meta.clone(),
            blocks: self.blocks.clone(),
            latest: self.latest,
            from: self.from.max(before),
        }
    }
    /// Live rows before a time, except those for which the index has a newer
    /// version. Only minutes that the summary cannot answer are read.
    pub fn count(
        &self,
        schema: &Schema,
        before: i64,
        changed: impl Fn(i64) -> bool,
        indexed: impl Fn(&[u8]) -> bool,
    ) -> Result<u64> {
        let (start, end) = (self.from, self.meta.end.min(before.saturating_sub(1)));
        let mut rows = 0;
        let mut open: Vec<(i64, i64)> = vec![];
        if start > end {
            return Ok(0);
        }
        for (minute, _, live) in self.minutes(schema)? {
            let first = minute.saturating_mul(MINUTE);
            let last = first.saturating_add(MINUTE - 1);
            if last < start || first > end {
                continue;
            }
            if first >= start && last <= end && !changed(minute) {
                rows += u64::from(live);
                continue;
            }
            let part = (first.max(start), last.min(end));
            match open.last_mut() {
                Some(o) if o.1.saturating_add(1) == part.0 => o.1 = part.1,
                _ => open.push(part),
            }
        }
        for range in open {
            let mut cursor = Cursor::new(self, schema, &[], 8192, range)?;
            while let Some(row) = cursor.pop()? {
                rows += u64::from(!row.deleted && !indexed(&row.key));
            }
        }
        Ok(rows)
    }
    pub fn load(
        meta: &Meta,
        day: i64,
        height: u64,
        joined: &HashMap<String, Arc<Block>>,
        verify: &(dyn Fn(&Segment) -> Result<PathBuf> + Sync),
    ) -> Result<Self> {
        let rows: u64 = meta.files.iter().map(File::rows).sum();
        if meta.start > meta.end
            || meta.start.div_euclid(DAY) != day
            || meta.end.div_euclid(DAY) != day
            || meta.height > height
            || meta.rows != rows
            || meta.live > meta.rows
            || meta.files.is_empty()
            || !meta.files.is_sorted_by(|a, b| a.first < b.first)
        {
            return Err(Error::internal("invalid time slice in manifest"));
        }
        let blocks = meta
            .files
            .iter()
            .map(|f| match joined.get(&f.segment.hash) {
                Some(block) if f.joined() && block.meta == f.segment => Ok(block.clone()),
                _ => Block::cold_block(verify(&f.segment)?, f.segment.clone()),
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            meta: meta.clone(),
            blocks,
            // The manifest stores whole minutes. Avoid opening every footer
            // at startup just to recover the tighter in-memory bound.
            latest: meta.end,
            from: meta.start,
        })
    }
    pub fn covers(&self, ts: i64) -> bool {
        (self.meta.start..=self.meta.end).contains(&ts)
    }
    fn footer(&self, block: usize, schema: &Schema) -> Result<Arc<Footer>> {
        let section = self.meta.files[block].section.as_ref();
        let section = section.map_or(0, |s| s.index as usize);
        let block = &self.blocks[block];
        let file = block.checked_file(false)?;
        #[cfg(feature = "test-controls")]
        let file = crate::scan_stats::Source(file, schema.series);
        #[cfg(not(feature = "test-controls"))]
        let _ = schema;
        footer(block, &file, section)
    }
    /// Files that can contain keys within the inclusive bounds.
    fn files(&self, low: &[u8], high: &[u8]) -> Range<usize> {
        let files = &self.meta.files;
        let end = files.partition_point(|f| f.first.as_slice() <= high);
        let start = files.partition_point(|f| f.first.as_slice() <= low);
        start.saturating_sub(1).min(end)..end
    }
    /// Current rows that pass the filter, except those `hidden` returns as
    /// changed since for a series, in ascending order. False if stopped.
    pub fn visit(
        &self,
        schema: &Schema,
        f: &Filter,
        cols: &[usize],
        batch: usize,
        hidden: Option<&Hidden<'_>>,
        emit: &mut dyn FnMut(Vec<Row>) -> Result<bool>,
    ) -> Result<bool> {
        let start = f.start.max(self.from);
        if start > self.latest || f.end < start {
            return Ok(true);
        }
        let exact = f.series_range(schema);
        let files = match &exact {
            Some((low, high)) => self.files(low, high),
            None => 0..self.blocks.len(),
        };
        let mut out = vec![];
        for i in files {
            let footer = self.footer(i, schema)?;
            let prefix = exact.as_ref().map(|(low, _)| &low[..low.len() - 8]);
            let spans = spans(&footer, start, f.end, prefix, |p| f.matches_series(p));
            if spans.is_empty() {
                continue;
            }
            let mut reader =
                Reader::open(&self.blocks[i], schema, footer.clone(), spans, cols, batch)?;
            let mut changed = (usize::MAX, vec![]);
            while let Some(b) = reader.next(|series, ts, gone| {
                if gone || ts < start || ts > f.end {
                    return false;
                }
                let Some(hidden) = hidden else { return true };
                if changed.0 != series {
                    changed = (series, hidden(&footer.summary.series[series].prefix));
                }
                changed.1.binary_search(&ts).is_err()
            })? {
                #[cfg(feature = "test-controls")]
                crate::scan_stats::tally(true, b.rows.len(), b.rows.len());
                out.extend(b.rows);
                if out.len() * 2 >= batch && !emit(std::mem::take(&mut out))? {
                    return Ok(false);
                }
            }
        }
        Ok(out.is_empty() || emit(out)?)
    }
    /// Look up sorted keys within this slice. Nearby keys share their pages.
    pub fn find(&self, schema: &Schema, keys: &[&[u8]]) -> Result<Vec<Option<Found>>> {
        let mut out = std::iter::repeat_with(|| None)
            .take(keys.len())
            .collect::<Vec<_>>();
        let mut at = 0;
        while at < keys.len() {
            let files = self.files(keys[at], keys[at]);
            // Limit the rows that one pass decodes.
            let limit = self
                .meta
                .files
                .get(files.end)
                .map_or(keys.len(), |next| {
                    keys.partition_point(|k| *k < next.first.as_slice())
                })
                .min(at + 512);
            if files.is_empty() {
                at = limit.max(at + 1);
                continue;
            }
            let file = files.end - 1;
            let footer = self.footer(file, schema)?;
            let mut wanted = HashMap::new();
            let mut spans: Vec<(Range<usize>, usize)> = vec![];
            for (i, key) in keys.iter().enumerate().take(limit).skip(at) {
                let Some((prefix, ts)) = unsigned_time(key)
                    .filter(|t| *t >= self.from)
                    .map(|t| (&key[..key.len() - 8], t))
                else {
                    continue;
                };
                let all = &footer.summary.series;
                let Ok(s) = all.binary_search_by(|s| s.prefix.as_slice().cmp(prefix)) else {
                    continue;
                };
                let span = all[s].span(ts, ts);
                if span.is_empty() {
                    continue;
                }
                wanted.insert((s, ts), i);
                let first = footer.offsets[s];
                let span = first + span.start..first + span.end;
                match spans.last_mut() {
                    Some((last, _)) if last.end >= span.end => {}
                    Some((last, same)) if *same == s && last.end > span.start => {
                        last.end = span.end
                    }
                    _ => spans.push((span, s)),
                }
            }
            if !spans.is_empty() {
                let block = &self.blocks[file];
                let mut reader = Reader::open(block, schema, footer, spans, &[], 8192)?;
                while let Some(b) =
                    reader.next(|series, ts, _| wanted.contains_key(&(series, ts)))?
                {
                    for i in 0..b.series.len() {
                        out[wanted[&(b.series[i], b.times[i])]] = Some(Found {
                            block: block.clone(),
                            offset: b.offsets[i],
                            version: b.versions[i],
                            deleted: b.deleted[i],
                        });
                    }
                }
            }
            at = limit.max(at + 1);
        }
        Ok(out)
    }
    /// Rows and live rows per minute.
    pub fn minutes(&self, schema: &Schema) -> Result<Vec<(i64, u32, u32)>> {
        let last = self.blocks.len() - 1;
        Ok(self.footer(last, schema)?.summary.minutes.clone())
    }
    /// Whether any key lies within the bounds, including deleted ones.
    pub fn occupied(&self, schema: &Schema, start: i64, end: i64) -> Result<bool> {
        let start = start.max(self.from);
        if start > self.latest || end < start {
            return Ok(false);
        }
        let mut edge = false;
        for (minute, _, _) in self.minutes(schema)? {
            let first = minute * MINUTE;
            let last = first + (MINUTE - 1);
            if first >= start && last <= end {
                return Ok(true);
            }
            edge |= first <= end && last >= start;
        }
        for (i, block) in self.blocks.iter().enumerate().filter(|_| edge) {
            let footer = self.footer(i, schema)?;
            let spans = spans(&footer, start, end, None, |_| true);
            if spans.is_empty() {
                continue;
            }
            let mut reader = Reader::open(block, schema, footer, spans, &[], 8192)?;
            while let Some(b) = reader.next(|_, ts, _| (start..=end).contains(&ts))? {
                if !b.times.is_empty() {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    /// Groups of consecutive rows of matching series that lie completely within
    /// the bounds, as first time, last time and rows. Also the number of
    /// tombstones they may contain. `series` sees each matching prefix.
    pub fn steps(
        &self,
        schema: &Schema,
        f: &Filter,
        mut series: impl FnMut(&[u8]),
    ) -> Result<(Vec<Step>, usize)> {
        let mut out = vec![];
        let mut deleted = 0;
        let start = f.start.max(self.from);
        if start > self.latest || f.end < start {
            return Ok((out, 0));
        }
        let mut previous = vec![];
        let exact = f.series_range(schema);
        let files = match &exact {
            Some((low, high)) => self.files(low, high),
            None => 0..self.blocks.len(),
        };
        for i in files {
            let footer = self.footer(i, schema)?;
            let prefix = exact.as_ref().map(|(low, _)| &low[..low.len() - 8]);
            for s in &footer.summary.series[footer.candidates(prefix)] {
                if !f.matches_series(&s.prefix) {
                    continue;
                }
                // A series can continue in the next file.
                if previous != s.prefix {
                    series(&s.prefix);
                    previous.clone_from(&s.prefix);
                }
                deleted += s.deleted as usize;
                let groups = s.times.len() - 1;
                for g in 0..groups {
                    let first = s.times[g];
                    let last = s.times[g + 1] - i64::from(g + 1 < groups);
                    if first >= start && last <= f.end {
                        out.push((first, last, (s.rows as usize - g * STEP).min(STEP)));
                    }
                }
            }
        }
        Ok((out, deleted))
    }
}
fn spans(
    footer: &Footer,
    start: i64,
    end: i64,
    exact: Option<&[u8]>,
    matches: impl Fn(&[u8]) -> bool,
) -> Vec<(Range<usize>, usize)> {
    footer
        .candidates(exact)
        .filter_map(|i| {
            let s = &footer.summary.series[i];
            let first = footer.offsets[i];
            let span = s.span(start, end);
            (!span.is_empty() && matches(&s.prefix))
                .then(|| (first + span.start..first + span.end, i))
        })
        .collect()
}

/// All rows of a time range of one slice in key order, including tombstones.
pub(crate) struct Cursor<'a> {
    slice: &'a Slice,
    schema: &'a Schema,
    cols: &'a [usize],
    batch: usize,
    start: i64,
    end: i64,
    file: usize,
    reader: Option<Reader<'a>>,
    queue: VecDeque<Stored>,
}
impl<'a> Cursor<'a> {
    pub fn new(
        slice: &'a Slice,
        schema: &'a Schema,
        cols: &'a [usize],
        batch: usize,
        (start, end): (i64, i64),
    ) -> Result<Self> {
        let mut c = Self {
            slice,
            schema,
            cols,
            batch,
            start: start.max(slice.from),
            end,
            file: 0,
            reader: None,
            queue: VecDeque::new(),
        };
        c.fill()?;
        Ok(c)
    }
    pub fn head(&self) -> Option<&Stored> {
        self.queue.front()
    }
    pub fn pop(&mut self) -> Result<Option<Stored>> {
        let row = self.queue.pop_front();
        self.fill()?;
        Ok(row)
    }
    fn fill(&mut self) -> Result<()> {
        while self.queue.is_empty() {
            let Some(reader) = &mut self.reader else {
                let Some(block) = self.slice.blocks.get(self.file) else {
                    return Ok(());
                };
                let footer = self.slice.footer(self.file, self.schema)?;
                let spans = spans(&footer, self.start, self.end, None, |_| true);
                self.file += 1;
                if !spans.is_empty() {
                    self.reader = Some(Reader::open(
                        block,
                        self.schema,
                        footer,
                        spans,
                        self.cols,
                        self.batch,
                    )?);
                }
                continue;
            };
            let (start, end) = (self.start, self.end);
            let Some(b) = reader.next(|_, ts, _| (start..=end).contains(&ts))? else {
                self.reader = None;
                continue;
            };
            let series = &reader.footer.summary.series;
            self.queue
                .extend(b.rows.into_iter().enumerate().map(|(i, row)| {
                    let prefix = &series[b.series[i]].prefix;
                    let mut key = Vec::with_capacity(prefix.len() + 8);
                    key.extend(prefix);
                    key.extend(signed(b.times[i]));
                    Stored {
                        key,
                        version: b.versions[i],
                        deleted: b.deleted[i],
                        row,
                    }
                }));
        }
        Ok(())
    }
}

/// Files of a slice with this many rows and bytes.
pub(crate) fn files(rows: u64, bytes: u64) -> usize {
    let by_rows = rows.div_ceil(FILE_ROWS as u64);
    by_rows.max(bytes.div_ceil(FILE_BYTES as u64)) as usize
}

/// Writes one slice from rows in strictly ascending key order.
pub(crate) struct Builder<'a> {
    #[cfg(feature = "test-controls")]
    crash_file: u8,
    dir: &'a Path,
    schema: &'a Schema,
    meta: Meta,
    blocks: Vec<Arc<Block>>,
    writer: Option<SegmentWriter>,
    /// The file continues with another slice, whatever its size.
    joined: bool,
    first: Vec<u8>,
    summary: Summary,
    minutes: BTreeMap<i64, (u32, u32)>,
    latest: i64,
    last: Vec<u8>,
}
impl<'a> Builder<'a> {
    pub fn new(dir: &'a Path, schema: &'a Schema, range: (i64, i64), height: u64) -> Self {
        Self {
            #[cfg(feature = "test-controls")]
            crash_file: crate::faults::slice_file(),
            dir,
            schema,
            meta: Meta {
                start: range.0,
                end: range.1,
                height,
                rows: 0,
                live: 0,
                files: vec![],
            },
            blocks: vec![],
            writer: None,
            joined: false,
            first: vec![],
            summary: Summary::default(),
            minutes: BTreeMap::new(),
            latest: i64::MIN,
            last: vec![],
        }
    }
    pub fn append(&mut self, mut items: &[DiskRow<'_>]) -> Result<()> {
        let limit = FILE_ROWS;
        #[cfg(feature = "test-controls")]
        let limit = if self.crash_file > 0 { 1000 } else { limit };
        let limit = if self.joined { usize::MAX } else { limit };
        while !items.is_empty() {
            // Only close a full file once more rows follow. The last file has
            // to describe the whole slice.
            let full = |w: &SegmentWriter| {
                w.rows >= limit || (w.size() >= FILE_BYTES && limit < usize::MAX)
            };
            if self.writer.as_ref().is_some_and(full) {
                self.close(vec![])?;
            }
            let room = limit - self.writer.as_ref().map_or(0, |w| w.rows);
            let (now, rest) = items.split_at(room.min(items.len()));
            for item in now {
                self.describe(item)?;
            }
            if self.first.is_empty() {
                self.first = now[0].key.to_vec();
            }
            if self.writer.is_none() {
                self.writer = Some(SegmentWriter::new(
                    self.dir,
                    self.schema,
                    &Options {
                        rows: GROUP_ROWS,
                        page: Some(PAGE_ROWS),
                        ..Options::default()
                    },
                )?);
            }
            let writer = self.writer.as_mut().expect("open slice file");
            writer.append(self.schema, now)?;
            items = rest;
        }
        Ok(())
    }
    fn describe(&mut self, item: &DiskRow<'_>) -> Result<()> {
        let ts = unsigned_time(item.key)
            .filter(|t| (self.meta.start..=self.meta.end).contains(t))
            .ok_or_else(|| Error::internal("row outside of its time slice"))?;
        if self.meta.rows > 0 && self.last.as_slice() >= item.key {
            return Err(Error::internal("time slice rows are not in key order"));
        }
        let prefix = &item.key[..item.key.len() - 8];
        if self
            .summary
            .series
            .last()
            .is_none_or(|s| s.prefix != prefix)
        {
            self.end_series();
            self.summary.series.push(Series {
                prefix: prefix.to_vec(),
                rows: 0,
                deleted: 0,
                times: vec![],
            });
        }
        let s = self.summary.series.last_mut().expect("current series");
        if (s.rows as usize).is_multiple_of(STEP) {
            s.times.push(ts);
        }
        s.rows += 1;
        let gone = item.row.is_none();
        s.deleted += u32::from(gone);
        let minute = self.minutes.entry(ts.div_euclid(MINUTE)).or_default();
        minute.0 += 1;
        minute.1 += u32::from(!gone);
        self.meta.rows += 1;
        self.meta.live += u64::from(!gone);
        self.last.clear();
        self.last.extend(item.key);
        Ok(())
    }
    fn end_series(&mut self) {
        if let (Some(s), Some(ts)) = (self.summary.series.last_mut(), unsigned_time(&self.last)) {
            self.latest = self.latest.max(ts);
            s.times.push(ts);
        }
    }
    fn describes(&mut self, minutes: Vec<(i64, u32, u32)>) -> Result<String> {
        self.end_series();
        let mut summary = std::mem::take(&mut self.summary);
        summary.minutes = minutes;
        summary.height = self.meta.height;
        let data = rmp_serde::to_vec(&summary).map_err(Error::internal)?;
        Ok(BASE.encode(data))
    }
    fn close(&mut self, minutes: Vec<(i64, u32, u32)>) -> Result<()> {
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        let entry = KeyValue::new(SUMMARY.into(), self.describes(minutes)?);
        #[cfg(feature = "test-controls")]
        if crate::faults::take(crate::faults::SLICE_FULL) {
            return Err(Error::internal(std::io::ErrorKind::StorageFull));
        }
        let block = writer.finish(self.dir, self.schema, vec![entry])?;
        #[cfg(feature = "test-controls")]
        if self.blocks.len() + 1 == usize::from(self.crash_file) {
            std::process::exit(86);
        }
        self.meta.files.push(File {
            segment: block.meta.clone(),
            first: std::mem::take(&mut self.first),
            section: None,
        });
        self.blocks.push(block);
        Ok(())
    }
    /// The finished slice, or none without any row.
    pub fn finish(mut self) -> Result<Option<Slice>> {
        let minutes = std::mem::take(&mut self.minutes);
        self.close(minutes.into_iter().map(|(m, n)| (m, n.0, n.1)).collect())?;
        Ok((!self.blocks.is_empty()).then_some(Slice {
            from: self.meta.start,
            latest: self.latest,
            meta: self.meta,
            blocks: self.blocks,
        }))
    }
}

/// Copy slices into one file, each with row groups of its own. Everything else
/// about them stays the same. A slice whose rows have all been deleted by time
/// has no copy.
pub(crate) fn join(
    dir: &Path,
    schema: &Schema,
    slices: &[Arc<Slice>],
    batch: usize,
    step: &dyn Fn(u64) -> Result<()>,
) -> Result<Vec<Option<Arc<Slice>>>> {
    let cols = (0..schema.columns.len()).collect::<Vec<_>>();
    let mut writer = None;
    let mut entries = vec![];
    let mut copies = vec![];
    let mut done = 0;
    for s in slices {
        for block in &s.blocks {
            block.confirm()?;
        }
        let mut b = Builder::new(dir, schema, (s.meta.start, s.meta.end), s.meta.height);
        b.joined = true;
        b.writer = writer.take();
        let before = b.writer.as_ref().map_or(0, SegmentWriter::size);
        let mut cursor = Cursor::new(s, schema, &cols, batch, (s.meta.start, s.meta.end))?;
        loop {
            let mut rows = Vec::with_capacity(batch);
            while rows.len() < batch
                && let Some(row) = cursor.pop()?
            {
                rows.push(row);
            }
            if rows.is_empty() {
                break;
            }
            done += rows.len() as u64;
            step(done)?;
            let items = rows.iter().map(|r| DiskRow {
                key: &r.key,
                version: r.version,
                row: (!r.deleted).then_some(r.row.as_slice()),
            });
            b.append(&items.collect::<Vec<_>>())?;
        }
        if b.meta.rows == 0 {
            writer = b.writer.take();
            copies.push(None);
            continue;
        }
        let index = entries.len();
        let minutes = std::mem::take(&mut b.minutes);
        let text = b.describes(minutes.into_iter().map(|(m, n)| (m, n.0, n.1)).collect())?;
        let key = match index {
            0 => SUMMARY.into(),
            n => format!("{SUMMARY}.{n}"),
        };
        entries.push(KeyValue::new(key, text));
        let mut w = b.writer.take().expect("open slice file");
        w.flush()?;
        let section = Section {
            index: index as u32,
            rows: b.meta.rows,
            bytes: (w.size() - before) as u64,
        };
        writer = Some(w);
        copies.push(Some((b.meta, b.first, b.latest, s.from, section)));
    }
    let Some(writer) = writer else {
        return Ok(slices.iter().map(|_| None).collect());
    };
    #[cfg(feature = "test-controls")]
    if crate::faults::take(crate::faults::SLICE_FULL) {
        return Err(Error::internal(std::io::ErrorKind::StorageFull));
    }
    let block = writer.finish(dir, schema, entries)?;
    let place = |(mut meta, first, latest, from, section): (Meta, _, _, _, _)| {
        meta.files = vec![File {
            segment: block.meta.clone(),
            first,
            section: Some(section),
        }];
        Arc::new(Slice {
            meta,
            blocks: vec![block.clone()],
            latest,
            from,
        })
    };
    Ok(copies.into_iter().map(|c| c.map(place)).collect())
}
