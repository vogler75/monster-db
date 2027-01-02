//! Persistent primary / series indexes. Every read view pins exactly the
//! immutable files and pending row versions that were live at its log index.
use crate::{
    access::Access,
    cold::{self, Builder, Cursor, Slice, Stored},
    error::{Error, Result},
    schema::{DAY, Key, Role, Schema, unsigned_time},
    secondary::{Order, Secondary, Span},
    storage::{Block, DiskRow, Options, Segment, SegmentWriter},
    value::{Row, Value},
};
pub(crate) struct SegmentInfo {
    pub file_name: String,
    pub source: &'static str,
    pub rows: usize,
    pub bytes: u64,
    pub bounds: Option<(i64, i64)>,
}

impl SegmentInfo {
    fn native(meta: &Segment, source: &'static str, bounds: Option<(i64, i64)>) -> Self {
        Self {
            file_name: format!("{}.parquet", meta.hash),
            source,
            rows: meta.rows,
            bytes: meta.size,
            bounds,
        }
    }
}

/// Size of checkpoint files and what the merge rule expects.
struct Limits {
    /// Rows of one file as the merge rule counts them. A higher value makes
    /// fewer files look fragmented already, so large days are rewritten more
    /// often. It is deliberately independent of the size of the files.
    merge_rows: usize,
    /// Rows in one file.
    file_rows: usize,
    /// Large rows reach this size first. The merge rule expects such files.
    file_bytes: usize,
    /// Rows in one row group. A file only grows by complete ones.
    group_rows: usize,
}
const LIMITS: Limits = Limits {
    merge_rows: 32768,
    file_rows: 1 << 20,
    file_bytes: 64 << 20,
    group_rows: 16384,
};
pub(crate) const MINUTE: i64 = 60_000_000_000;
/// Files of a past day must be this old before the day counts as finished.
/// Late data and backfills would otherwise rewrite it again and again.
const SETTLE: Duration = Duration::from_secs(3600);
/// Files with late points that a large finished day keeps beside its full ones.
const LATE_FILES: usize = 4;
/// A finished day keeps small slices beside a large one for this long. Most late
/// points arrive until then, and each rewrite writes the whole day.
const LEFTOVER: Duration = Duration::from_secs(86400);
/// Larger days keep them. A few late points are not worth that much work.
const LEFTOVER_ROWS: u64 = 1 << 22;
/// Size of a file with the days of one month.
const MONTH_BYTES: u64 = if cfg!(test) { 48 << 10 } else { 128 << 20 };
/// More rows would cost too much memory for the footer.
const MONTH_ROWS: u64 = 1 << 25;

/// Row allowance for merging finished days in one checkpoint. A backlog is
/// spread over several checkpoints instead of delaying pending writes.
pub(crate) struct MergeBudget(AtomicUsize);
impl Default for MergeBudget {
    fn default() -> Self {
        Self(AtomicUsize::new(1 << 20))
    }
}
impl MergeBudget {
    /// Any day fits while something is left. Charge a minimum for each file.
    fn take(&self, rows: usize) -> bool {
        self.0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                (left > 0).then(|| left.saturating_sub(rows.max(4096)))
            })
            .is_ok()
    }
}
/// Memory of one indexed key besides its bytes: its entries in the ordered
/// maps and the allocator. Measured with 100 and 10,000 series.
const KEY_BYTES: usize = 200;
fn weight(key: &[u8]) -> usize {
    key.len() + KEY_BYTES
}
/// Estimated index memory of stored rows, before their keys are known.
pub(crate) fn estimate(rows: usize) -> usize {
    rows.saturating_mul(KEY_BYTES + 60)
}
type SharedKey = Arc<[u8]>;
use imbl::{OrdMap, OrdSet};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

#[derive(Debug, Clone)]
enum Location {
    Pending(Arc<Row>),
    Disk(Arc<Block>, usize),
    Patched(Arc<PatchedRow>),
    Deleted,
}
// A sparse observation over a wide persisted row must not pull the entire
// document into the pending WAL tail. Pin its base until the next checkpoint,
// which writes a normal complete row. A second patch replaces the same overlay.
#[derive(Debug, Clone)]
struct PatchedRow {
    file: Arc<Block>,
    offset: usize,
    cells: BTreeMap<usize, Value>,
}
#[derive(Debug, Clone)]
struct Entry {
    version: u64,
    location: Location,
}
impl Entry {
    fn deleted(&self) -> bool {
        matches!(self.location, Location::Deleted)
    }
    fn file(&self) -> Option<&Block> {
        match &self.location {
            Location::Disk(file, _) => Some(file),
            Location::Patched(p) => Some(&p.file),
            Location::Pending(_) | Location::Deleted => None,
        }
    }
}

type HourProofs = [Arc<OnceLock<[u8; 32]>>; 24];
type HourDigests = [[u8; 32]; 24];

fn hour(ts: i64) -> usize {
    (ts.rem_euclid(DAY) / (60 * MINUTE)) as usize
}

/// One comparison of a pinned snapshot. The caller can observe its progress
/// and stop it. Reuse trusts digests this process computed from the same rows.
#[derive(Debug, Default)]
pub struct Scan {
    pub reuse: bool,
    pub rows: AtomicU64,
    pub cancelled: AtomicBool,
}
impl Scan {
    fn step(&self, rows: usize) -> Result<()> {
        #[cfg(feature = "test-controls")]
        crate::faults::slow_hash();
        self.rows.fetch_add(rows as u64, Ordering::Release);
        if self.cancelled.load(Ordering::Acquire) {
            return Err(Error::unavailable("replica comparison cancelled"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
struct Partition {
    index: OrdMap<SharedKey, Entry>,
    dirty: OrdSet<SharedKey>,
    minutes: OrdMap<i64, OrdSet<SharedKey>>,
    /// Earliest indexed timestamp, including corrections and tombstones.
    first_indexed: Option<i64>,
    // One encoded tag tuple per occupied day and series. The same key
    // encoding is used in the ordered row index, ending in an eight-byte
    // sortable time. Late arrivals only add a prefix if it is new.
    series: OrdSet<SharedKey>,
    blocks: Vec<Arc<Block>>,
    /// Time ranges by their start whose older rows are only in files. An
    /// indexed key within such a range has changed since and takes precedence.
    cold: OrdMap<i64, Arc<Slice>>,
    /// Files of the current manifest that loading has already replaced.
    superseded: Vec<Arc<Block>>,
    /// Rows that are not deleted, in the index and in the slices.
    live: u64,
    /// Estimated memory of the key index.
    bytes: usize,
    // Each immutable snapshot can reuse unaffected UTC hours through writes
    // and local compaction. Active-active digests omit local row versions,
    // replicas of one log include them.
    verified: OnceLock<Box<HourProofs>>,
    replicated: OnceLock<Box<HourProofs>>,
}
impl Partition {
    fn proven(&self) -> bool {
        self.verified.get().is_some() || self.replicated.get().is_some()
    }
    fn invalidate_proof(&mut self, ts: Option<i64>) {
        for proofs in [&mut self.verified, &mut self.replicated] {
            if let Some(hours) = proofs.get_mut() {
                let slot = &mut hours[hour(ts.unwrap_or(0))];
                // A verifier may still be populating the older snapshot's slot.
                if let Some(lock) = Arc::get_mut(slot) {
                    lock.take();
                } else {
                    *slot = Arc::default();
                }
            }
        }
    }
    fn record_time(&mut self, key: &SharedKey, ts: i64) {
        self.first_indexed = Some(self.first_indexed.map_or(ts, |t| t.min(ts)));
        self.minutes
            .entry(ts.div_euclid(MINUTE))
            .or_default()
            .insert(key.clone());
        let prefix = &key[..key.len() - 8];
        if !self.series.contains(prefix) {
            self.series.insert(SharedKey::from(prefix));
        }
    }
    /// Live rows before a time.
    fn count_before(&self, schema: &Schema, before: i64) -> Result<u64> {
        let last = before.saturating_sub(1).div_euclid(MINUTE);
        let early = |k: &SharedKey| unsigned_time(k).is_some_and(|t| t < before);
        let indexed = self.minutes.range(..=last).flat_map(|(_, keys)| keys);
        let mut rows = indexed
            .filter(|k| early(k) && !self.index[*k].deleted())
            .count() as u64;
        for slice in self.slices(i64::MIN, before.saturating_sub(1)) {
            rows += slice.count(
                schema,
                before,
                |minute| self.minutes.contains_key(&minute),
                |key| self.index.contains_key(key),
            )?;
        }
        Ok(rows)
    }
    /// Remove everything before a time that is not newer than a log index.
    fn cut(&mut self, before: i64, height: u64) {
        let last = before.saturating_sub(1).div_euclid(MINUTE);
        let old = |k: &SharedKey| {
            self.index[k].version <= height && unsigned_time(k).is_some_and(|t| t < before)
        };
        let mut gone = vec![];
        for (&minute, keys) in self.minutes.range(..=last) {
            let old = keys.iter().filter(|k| old(k)).cloned().collect::<Vec<_>>();
            gone.push((minute, old.len() == keys.len(), old));
        }
        let slices = self.slices(i64::MIN, before.saturating_sub(1));
        let slices = slices
            .filter(|s| s.meta.height <= height)
            .cloned()
            .collect::<Vec<_>>();
        for s in slices {
            if s.meta.end < before {
                self.cold.remove(&s.meta.start);
            } else {
                self.cold.insert(s.meta.start, Arc::new(s.cut(before)));
            }
        }
        self.forget(gone);
        self.verified = OnceLock::new();
        self.replicated = OnceLock::new();
    }
    /// Remove keys from the index, given by minute and whether it has no others.
    fn forget(&mut self, gone: Vec<(i64, bool, Vec<SharedKey>)>) {
        for (minute, all, keys) in &gone {
            if *all {
                self.minutes.remove(minute);
            } else if let Some(left) = self.minutes.get_mut(minute) {
                for k in keys {
                    left.remove(k);
                }
            }
        }
        let mut gone = gone
            .into_iter()
            .flat_map(|(_, _, keys)| keys)
            .collect::<Vec<_>>();
        if gone.is_empty() {
            return;
        }
        for k in &gone {
            self.bytes -= weight(k);
            self.dirty.remove(k);
        }
        if gone.len() * 2 > self.index.len() {
            gone.sort_unstable();
            let mut next = gone.iter().peekable();
            let left = self.index.iter().filter(|(k, _)| {
                // Both are in key order.
                let found = next.peek().is_some_and(|g| *g == *k);
                if found {
                    next.next();
                }
                !found
            });
            self.index = left.map(|(k, e)| (k.clone(), e.clone())).collect();
        } else {
            for k in &gone {
                self.index.remove(k);
            }
        }
        let mut series = OrdSet::new();
        self.first_indexed = None;
        let mut previous: &[u8] = &[];
        for k in self.index.keys() {
            let prefix = &k[..k.len() - 8];
            if prefix != previous || series.is_empty() {
                // Keys of each series are in ascending time order.
                if let Some(ts) = unsigned_time(k) {
                    self.first_indexed = Some(self.first_indexed.map_or(ts, |t| t.min(ts)));
                }
                let shared = self.series.get(prefix).cloned();
                series.insert(shared.unwrap_or_else(|| SharedKey::from(prefix)));
                previous = prefix;
            }
        }
        self.series = series;
        // Drop files without a current row. A tombstone does not know its file,
        // so write those that remain once more.
        let used = self
            .index
            .values()
            .filter_map(|e| e.file())
            .map(|b| b.meta.hash.clone())
            .collect::<datafusion::common::HashSet<_>>();
        let files = self.blocks.len();
        self.blocks.retain(|b| used.contains(&b.meta.hash));
        if self.blocks.len() < files {
            let deleted = self.index.iter().filter(|(_, e)| e.deleted());
            self.dirty.extend(deleted.map(|(k, _)| k.clone()));
        }
    }
    fn slice(&self, ts: i64) -> Option<&Arc<Slice>> {
        let (_, slice) = self.cold.range(..=ts).next_back()?;
        (ts <= slice.latest).then_some(slice)
    }
    fn slices(&self, start: i64, end: i64) -> impl Iterator<Item = &Arc<Slice>> {
        self.cold
            .values()
            .filter(move |s| s.meta.start <= end && s.meta.end >= start)
    }
    /// Whether a range has keys in the index. The range has whole minutes.
    fn changed(&self, slice: &Slice) -> bool {
        let range = slice.meta.start.div_euclid(MINUTE)..=slice.meta.end.div_euclid(MINUTE);
        self.minutes.range(range).next().is_some()
    }
    /// Indexed keys of one series within inclusive bounds.
    fn times(
        &self,
        prefix: &[u8],
        start: i64,
        end: i64,
    ) -> impl DoubleEndedIterator<Item = (&SharedKey, &Entry)> {
        use std::ops::Bound::Included;
        let bound = |t| {
            let mut bytes = prefix.to_vec();
            bytes.extend(crate::schema::signed(t));
            bytes
        };
        self.index.range::<_, [u8]>((
            Included(bound(start).as_slice()),
            Included(bound(end).as_slice()),
        ))
    }
    /// Average index memory of one key.
    fn average(&self) -> usize {
        self.bytes / self.index.len().max(1)
    }
    /// Whether testing a tag predicate once per series and seeking the matching
    /// ones beats testing each key, of the given minutes or of the whole day.
    fn few_series(&self, minutes: Option<std::ops::RangeInclusive<i64>>) -> bool {
        let keys = match minutes {
            Some(range) => self.minutes.range(range).map(|(_, m)| m.len()).sum(),
            None => self.index.len(),
        };
        self.series.len().saturating_mul(4) < keys
    }
    fn stored_rows(&self) -> usize {
        self.blocks.iter().map(|b| b.meta.rows).sum()
    }
    /// Number of files that the merge rule expects for the indexed rows. Large
    /// rows need more files than their number suggests. Without them, a day
    /// that was just merged would look fragmented again.
    fn ideal_blocks(&self, limits: &Limits) -> usize {
        self.blocks_of(limits.merge_rows, limits)
    }
    fn blocks_of(&self, file_rows: usize, limits: &Limits) -> usize {
        let rows = self.index.len();
        let bytes: u64 = self.blocks.iter().map(|b| b.meta.size).sum();
        // Files can also contain replaced rows, which a merge leaves out.
        let expected = u128::from(bytes) * rows as u128 / self.stored_rows().max(1) as u128;
        let by_size = expected.div_ceil(limits.file_bytes as u128) as usize;
        rows.div_ceil(file_rows).max(by_size)
    }
    /// Whether to merge a day with new rows, because it has too many files or
    /// too many replaced rows. A file counts by its rows for the latter, as a
    /// large table can have all of its old versions in very few files.
    fn crowded(&self, limits: &Limits) -> bool {
        let units: usize = self
            .blocks
            .iter()
            .map(|b| b.meta.rows.div_ceil(limits.merge_rows))
            .sum();
        let replaced = self.stored_rows().saturating_sub(self.index.len());
        self.blocks.len() > self.ideal_blocks(limits).saturating_mul(2).max(5)
            || (units >= 6 && replaced > self.index.len() / 3)
    }
    /// Whether an unchanged day has avoidable files and none is recent.
    /// It receives no more rows, so its files become as large as possible. Large
    /// days tolerate a few extra files before a complete rewrite, because late
    /// points can still arrive.
    fn settled(&self, now: SystemTime, limits: &Limits) -> bool {
        let full = self.blocks_of(limits.file_rows, limits);
        let extra = (self.ideal_blocks(limits) / 4).min(LATE_FILES);
        self.dirty.is_empty()
            && self.blocks.len() > full + extra.max(full / 4)
            && self.blocks.iter().all(|b| {
                b.modified()
                    .and_then(|time| now.duration_since(time).ok())
                    .is_some_and(|age| age >= SETTLE)
            })
    }
}
/// Checkpoint files of one partition, for the choice of files to merge.
pub(crate) struct Fragment {
    pub day: i64,
    pub hashes: Vec<String>,
    pub bytes: u64,
    /// Files of slices, which have their own background merge.
    pub cold: Vec<String>,
    pub slices: usize,
    pub cold_bytes: u64,
    /// Rows in the index and in the slices.
    pub rows: u64,
    /// The fewest checkpoint files that hold the rows in the index.
    pub least: usize,
}
/// A pinned partition whose files become one.
pub(crate) struct Merging {
    table: Table,
    day: i64,
    horizon: u64,
}
/// A file with the stored rows of a partition that is not part of it yet.
pub(crate) struct MergedFiles {
    id: String,
    day: i64,
    inputs: Vec<Weak<Block>>,
    cold: Vec<Weak<Slice>>,
    purges: Purges,
    keys: Vec<(SharedKey, u64)>,
    forgotten: Vec<(SharedKey, u64)>,
    pub file: Arc<Block>,
}
impl Partition {
    fn cold_files(&self) -> impl Iterator<Item = &Arc<Block>> {
        self.cold.values().flat_map(|s| &s.blocks)
    }
    /// Files that belong to this day alone.
    fn own_files(&self) -> impl Iterator<Item = &Arc<Block>> {
        let cold = self
            .cold
            .values()
            .flat_map(|s| s.blocks.iter().zip(&s.meta.files));
        let cold = cold.filter(|(_, f)| !f.joined()).map(|(b, _)| b);
        self.blocks.iter().chain(cold)
    }
    /// Time since the last of these files was written.
    fn quiet(&self, now: SystemTime) -> Duration {
        let age = |b: &Arc<Block>| b.modified().and_then(|t| now.duration_since(t).ok());
        let ages = self.own_files().map(|b| age(b).unwrap_or_default());
        ages.min().unwrap_or(Duration::MAX)
    }
    /// Whole minutes around all rows.
    fn range(&self) -> Option<(i64, i64)> {
        let hot = |m: Option<(&i64, _)>| m.map(|(m, _)| m.saturating_mul(MINUTE));
        let first = hot(self.minutes.get_min().map(|(m, k)| (m, k)));
        let last = hot(self.minutes.get_max().map(|(m, k)| (m, k)));
        let start = self
            .cold
            .values()
            .map(|s| s.meta.start)
            .chain(first)
            .min()?;
        let end = self.cold.values().map(|s| s.meta.end);
        let end = end
            .chain(last.map(|t| t.saturating_add(MINUTE - 1)))
            .max()?;
        Some((start, end))
    }
    /// The fewest files for the rows in the index.
    fn least(&self, limits: &Limits) -> usize {
        let bytes: u64 = self.blocks.iter().map(|b| b.meta.size).sum();
        let by_rows = self.index.len().div_ceil(limits.file_rows);
        by_rows.max(bytes.div_ceil(limits.file_bytes as u64) as usize)
    }
}
impl Merging {
    pub fn paths(&self) -> Vec<PathBuf> {
        let part = &self.table.parts[&self.day];
        part.blocks.iter().map(|b| b.path.clone()).collect()
    }
    /// Write the rows of all files except those that have changed since. The
    /// error is a file that did not have room for all of them, or none
    /// if no stored row is left.
    pub fn run(
        self,
        dir: &Path,
        step: &dyn Fn(u64, u64) -> Result<()>,
    ) -> Result<std::result::Result<MergedFiles, Option<PathBuf>>> {
        let part = &self.table.parts[&self.day];
        let old = |e: &Entry| !self.table.schema.series && e.deleted() && e.version <= self.horizon;
        let stored = || part.index.iter().filter(|(k, _)| !part.dirty.contains(*k));
        let keys = stored().filter(|(_, e)| !old(e)).map(|(k, _)| k);
        let keys = keys.collect::<Vec<_>>();
        if keys.is_empty() {
            return Ok(Err(None));
        }
        let total = keys.len() as u64;
        let cols = self.table.columns();
        let written = |rows: usize| step(rows as u64, total);
        let (file, entries) = self
            .table
            .write_file(dir, part, &keys, &cols, &LIMITS, &written)?;
        if entries.len() < keys.len() {
            return Ok(Err(Some(file.path.clone())));
        }
        let versions = keys.into_iter().cloned();
        Ok(Ok(MergedFiles {
            id: self.table.schema.id.clone(),
            day: self.day,
            inputs: part.blocks.iter().map(Arc::downgrade).collect(),
            cold: part.cold.values().map(Arc::downgrade).collect(),
            purges: self.table.purges.clone(),
            keys: versions.zip(entries.iter().map(|e| e.version)).collect(),
            forgotten: stored()
                .filter(|(_, e)| old(e))
                .map(|(k, e)| (k.clone(), e.version))
                .collect(),
            file,
        }))
    }
}
/// Deleted keys of an ordinary table that alone justify a merge.
const DEAD_KEYS: usize = 10_000;
#[derive(Clone, Debug)]
pub struct Table {
    pub schema: Arc<Schema>,
    parts: OrdMap<i64, Arc<Partition>>,
    pub(crate) runs: OrdMap<i64, Arc<crate::bulk::Run>>,
    pub(crate) directory: crate::tag_index::Directory,
    pub rows: u64,
    pub last_write: u64,
    // Conservative high-water marks bound variable-width query batches,
    // regardless of the compression ratio of the source blocks.
    widths: Arc<Vec<usize>>,
    /// Tags and fields that each measurement of a shared table has ever used.
    pub(crate) measurements: Measurements,
    pub(crate) indexes: Vec<Secondary>,
    pub(crate) purges: Purges,
}
/// Deletions by time, as the exclusive end and the log index. Older points up to
/// this index are gone, although files can still have them. Later entries have
/// an earlier end, others are obsolete.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Purges(Vec<(i64, u64)>);
impl Purges {
    /// More of them would slow down each write.
    const MOST: usize = 256;
    fn add(&mut self, before: i64, index: u64) {
        self.0.retain(|p| p.0 > before);
        self.0.push((before, index));
    }
    /// Points of a time up to this log index are gone.
    fn height(&self, ts: i64) -> u64 {
        let last = self.0.iter().rev().find(|p| p.0 > ts);
        last.map_or(0, |p| p.1)
    }
    /// Rows of a file up to a log index are gone before this time.
    fn end(&self, height: u64) -> Option<i64> {
        self.0.iter().find(|p| p.1 >= height).map(|p| p.0)
    }
}
/// One loaded day that is not part of its table yet.
pub(crate) struct LoadedPart(Partition);
impl LoadedPart {
    pub fn index_size(&self) -> usize {
        self.0.bytes
    }
}
pub(crate) type Measurements = OrdMap<String, Arc<BTreeSet<u16>>>;
#[derive(Clone, Debug, Deserialize)]
pub struct TableImage {
    pub schema: Arc<Schema>,
    pub parts: BTreeMap<i64, Vec<Segment>>,
    pub last_write: u64,
    #[serde(default)]
    widths: Arc<Vec<usize>>,
    #[serde(default)]
    pub runs: Vec<crate::bulk::Meta>,
    #[serde(default)]
    measurements: Measurements,
    /// Slices by day. An older version rejects a manifest with more fields than
    /// it knows instead of missing rows or deletions.
    #[serde(default)]
    pub cold: BTreeMap<i64, cold::Day>,
    #[serde(default)]
    purges: Purges,
    /// Files with several uploads each.
    #[serde(default)]
    pub merged: Vec<crate::bulk::Merged>,
}
impl TableImage {
    /// Files that several days share, each opened once.
    pub(crate) fn joined(
        &self,
        verify: &(dyn Fn(&Segment) -> Result<PathBuf> + Sync),
    ) -> Result<HashMap<String, Arc<Block>>> {
        use rayon::prelude::*;
        let files = self.cold.values().flat_map(|d| &d.slices);
        let files = files.flat_map(|s| &s.files).filter(|f| f.joined());
        let files = files.map(|f| (&f.segment.hash, &f.segment));
        let files = files.collect::<BTreeMap<_, _>>();
        let open = |s: &Segment| Block::cold_block(verify(s)?, s.clone());
        files
            .into_par_iter()
            .map(|(hash, s)| Ok((hash.clone(), open(s)?)))
            .collect()
    }
}
// Fields are stored by position, so one that is used needs all before it.
impl Serialize for TableImage {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let len = if !self.merged.is_empty() {
            9
        } else if self.purges != Purges::default() {
            8
        } else if !self.cold.is_empty() {
            7
        } else {
            6
        };
        let mut out = s.serialize_struct("TableImage", len)?;
        out.serialize_field("schema", &self.schema)?;
        out.serialize_field("parts", &self.parts)?;
        out.serialize_field("last_write", &self.last_write)?;
        out.serialize_field("widths", &self.widths)?;
        out.serialize_field("runs", &self.runs)?;
        out.serialize_field("measurements", &self.measurements)?;
        if len >= 7 {
            out.serialize_field("cold", &self.cold)?;
        }
        if len >= 8 {
            out.serialize_field("purges", &self.purges)?;
        }
        if len >= 9 {
            out.serialize_field("merged", &self.merged)?;
        }
        out.end()
    }
}
/// Stored versions of keys that are not in the index.
pub(crate) struct Prior(BTreeMap<Key, Entry>);
#[derive(Clone, Debug)]
pub struct Filter {
    /// Inclusive nanosecond bounds. Unconstrained for ordinary tables.
    pub start: i64,
    pub end: i64,
    pub tags: BTreeMap<usize, String>,
    /// Conjunctive predicates only. A missing label has the empty value
    /// for the Influx and Prometheus matchers.
    pub patterns: Vec<(usize, regex::Regex, bool)>,
    /// Tags that must have one of the listed values.
    pub sets: Vec<(usize, Arc<TagSet>)>,
    /// Columns that must have a value. Only skips row groups without any.
    pub present: Vec<usize>,
    pub key: Option<Key>,
    /// Key ranges of an ordinary table that contain all matching rows.
    pub(crate) access: Option<Access>,
}
#[derive(Debug)]
pub struct TagSet {
    values: datafusion::common::HashSet<String>,
    sorted: Vec<String>,
}
impl TagSet {
    pub fn new<'a>(values: impl Iterator<Item = &'a str>) -> Self {
        let values: datafusion::common::HashSet<_> = values.map(str::to_owned).collect();
        let mut sorted: Vec<_> = values.iter().cloned().collect();
        sorted.sort_unstable();
        Self { values, sorted }
    }
    pub fn contains(&self, v: &str) -> bool {
        self.values.contains(v)
    }
    /// Whether any value lies within the bounds of a Parquet column chunk.
    pub fn overlaps(&self, min: Option<&[u8]>, max: Option<&[u8]>) -> bool {
        let first = min.map_or(0, |min| self.sorted.partition_point(|v| v.as_bytes() < min));
        self.sorted
            .get(first)
            .is_some_and(|v| max.is_none_or(|max| v.as_bytes() <= max))
    }
}
impl Filter {
    pub fn by_tag(&self) -> bool {
        !self.tags.is_empty() || !self.patterns.is_empty() || !self.sets.is_empty()
    }
}
impl Default for Filter {
    fn default() -> Self {
        Self {
            start: i64::MIN,
            end: i64::MAX,
            tags: BTreeMap::new(),
            patterns: Vec::new(),
            sets: Vec::new(),
            present: Vec::new(),
            key: None,
            access: None,
        }
    }
}
impl Filter {
    fn matches(&self, key: &[u8]) -> bool {
        if unsigned_time(key).is_none_or(|t| t < self.start || t > self.end) {
            return false;
        }
        self.matches_series(&key[..key.len() - 8])
    }
    pub(crate) fn matches_series(&self, prefix: &[u8]) -> bool {
        fn tag(mut bytes: &[u8], index: usize) -> Option<&str> {
            while bytes.len() > 2 {
                let i = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
                bytes = &bytes[2..];
                let len = bytes.iter().position(|&b| b == 0)?;
                if i == index + 1 {
                    return std::str::from_utf8(&bytes[..len]).ok();
                }
                if i > index + 1 {
                    break;
                }
                bytes = &bytes[len + 1..];
            }
            None
        }
        self.tags
            .iter()
            .all(|(&i, v)| tag(prefix, i) == Some(v.as_str()))
            && self.patterns.iter().all(|(i, re, positive)| {
                re.is_match(tag(prefix, *i).unwrap_or_default()) == *positive
            })
            && self
                .sets
                .iter()
                .all(|(i, set)| tag(prefix, *i).is_some_and(|v| set.contains(v)))
    }
    pub(crate) fn series_range(&self, s: &Schema) -> Option<(Vec<u8>, Vec<u8>)> {
        if self.tags.len() != s.indices(Role::Tag).count() {
            return None;
        }
        let mut row = vec![Value::Null; s.columns.len()];
        for i in s.indices(Role::Tag) {
            row[i] = Value::Text(self.tags.get(&i)?.clone())
        }
        let t = s.time()?;
        row[t] = Value::Time(self.start);
        let begin = s.key(&row).ok()?.bytes;
        row[t] = Value::Time(self.end);
        Some((begin, s.key(&row).ok()?.bytes))
    }
}
/// Batches of locations already selected by the key index. Grouping by file
/// lets the reader issue a single row-selection with a projection per block.
fn materialize<'a>(
    s: &Schema,
    items: impl Iterator<Item = &'a Entry>,
    cols: &[usize],
) -> Result<Vec<Row>> {
    type Selection<'b> = (&'b Block, Vec<(usize, usize)>);
    let mut groups: HashMap<&str, Selection<'_>> = HashMap::new();
    let mut out = Vec::with_capacity(items.size_hint().0);
    let mut patches = vec![];
    for e in items {
        match &e.location {
            Location::Deleted => out.push(vec![]),
            Location::Pending(row) => out.push(
                cols.iter()
                    .map(|&i| row.get(i).cloned().unwrap_or_default())
                    .collect(),
            ),
            Location::Disk(..) | Location::Patched(_) => {
                let (file, offset) = match &e.location {
                    Location::Disk(file, offset) => (file, *offset),
                    Location::Patched(p) => {
                        patches.push((out.len(), p));
                        (&p.file, p.offset)
                    }
                    _ => unreachable!(),
                };
                groups
                    .entry(&file.meta.hash)
                    .or_insert_with(|| (file, vec![]))
                    .1
                    .push((offset, out.len()));
                out.push(vec![]);
            }
        }
    }
    for (block, mut positions) in groups.into_values() {
        positions.sort_unstable();
        let offsets = positions.iter().map(|(i, _)| *i).collect::<Vec<_>>();
        let rows = block.read(s, &offsets, cols)?;
        for ((_, dst), row) in positions.into_iter().zip(rows) {
            out[dst] = row
        }
    }
    for (dst, patch) in patches {
        for (i, col) in cols.iter().enumerate() {
            if let Some(value) = patch.cells.get(col) {
                out[dst][i] = value.clone();
            }
        }
    }
    Ok(out)
}

impl Table {
    /// Origin-neutral verification of one changed partition. Versions are
    /// local MVCC positions. Preserve keys and tombstones, omit those positions.
    pub(crate) fn hash_active(
        &self,
        day: i64,
        hash: &mut sha2::Sha256,
        sql: &crate::active::SqlHistory,
    ) -> Result<()> {
        use sha2::Digest;
        let Some(p) = self.parts.get(&day) else {
            return Ok(());
        };
        // A stamp can retire when the other writer advances, independent
        // of any row mutation. Keep it outside the cached value digest.
        if !self.schema.series && !sql.is_empty() {
            for (key, entry) in &p.index {
                if let Some(stamp) = sql.stamp(entry.version) {
                    hash.update(rmp_serde::to_vec(&(key, stamp)).map_err(Error::internal)?);
                }
            }
        }
        let hours = p.verified.get_or_init(Box::default);
        let used = if self.schema.series { 24 } else { 1 };
        let wanted = std::array::from_fn(|h| h < used && hours[h].get().is_none());
        if wanted.contains(&true) {
            let fresh = self.hash_hours(day, p, wanted, false, &Scan::default())?;
            for (slot, digest) in hours.iter().zip(fresh).take(used) {
                let _ = slot.set(digest);
            }
        }
        for slot in hours.iter().take(used) {
            hash.update(slot.get().unwrap());
        }
        Ok(())
    }

    /// Digest the given UTC hours in one pass in key order. Files are ordered
    /// by key, so one pass per hour would decode every page 24 times. The order
    /// does not depend on which rows are indexed and which are in slices.
    fn hash_hours(
        &self,
        day: i64,
        p: &Partition,
        wanted: [bool; 24],
        versions: bool,
        scan: &Scan,
    ) -> Result<HourDigests> {
        use sha2::Digest;
        let slot = |key: &[u8]| {
            if self.schema.series {
                hour(unsigned_time(key).unwrap_or(0))
            } else {
                0
            }
        };
        let mut hashes = std::array::from_fn::<_, 24, _>(|_| sha2::Sha256::new());
        let first = wanted.iter().position(|w| *w).unwrap_or(0) as i64;
        let last = wanted.iter().rposition(|w| *w).unwrap_or(0) as i64;
        let start = day.saturating_mul(DAY);
        let range = (
            start.saturating_add(first * 60 * MINUTE),
            start.saturating_add((last + 1) * 60 * MINUTE - 1),
        );
        // Replicas drop the deleted keys of an ordinary table at their own time.
        let forget = versions && !self.schema.series;
        let hot = p
            .index
            .iter()
            .filter(|(key, e)| wanted[slot(key)] && !(forget && e.deleted()));
        self.merged(p, range, hot, &mut |rows| {
            let count = rows.len();
            for r in rows.into_iter().filter(|r| wanted[slot(&r.key)]) {
                let bytes = if versions {
                    rmp_serde::to_vec(&(&r.key, r.version, r.deleted, r.row))
                } else {
                    rmp_serde::to_vec(&(&r.key, r.deleted, r.row))
                };
                hashes[slot(&r.key)].update(bytes.map_err(Error::internal)?);
            }
            scan.step(count)
        })?;
        Ok(hashes.map(|h| h.finalize().into()))
    }

    /// Every stored version for comparisons in tests.
    #[cfg(test)]
    pub(crate) fn dump(&self) -> Vec<String> {
        let mut out = vec![];
        for p in self.parts.values() {
            self.merged(p, (i64::MIN, i64::MAX), p.index.iter(), &mut |rows| {
                out.extend(rows.iter().map(|r| format!("{r:?}")));
                Ok(())
            })
            .unwrap();
        }
        out
    }

    /// The current rows of the given indexed keys and of all slices within a
    /// time range in key order, including tombstones. An indexed key wins.
    fn merged<'a>(
        &self,
        p: &'a Partition,
        range: (i64, i64),
        hot: impl Iterator<Item = (&'a SharedKey, &'a Entry)>,
        emit: &mut dyn FnMut(Vec<Stored>) -> Result<()>,
    ) -> Result<()> {
        enum Item<'a> {
            Hot(&'a SharedKey, &'a Entry),
            Cold(Stored),
        }
        let cols = self.columns();
        let batch = self.batch_size(&cols);
        let flush = |items: &mut Vec<Item<'a>>, emit: &mut dyn FnMut(Vec<Stored>) -> Result<()>| {
            let entries = items.iter().filter_map(|i| match i {
                Item::Hot(_, e) => Some(*e),
                Item::Cold(_) => None,
            });
            let mut rows = materialize(&self.schema, entries, &cols)?.into_iter();
            let rows = items
                .drain(..)
                .map(|item| match item {
                    Item::Cold(row) => row,
                    Item::Hot(key, e) => Stored {
                        key: key.to_vec(),
                        version: e.version,
                        deleted: matches!(e.location, Location::Deleted),
                        row: rows.next().unwrap_or_default(),
                    },
                })
                .collect();
            emit(rows)
        };
        let slices = if self.schema.series {
            p.slices(range.0, range.1).collect::<Vec<_>>()
        } else {
            vec![]
        };
        // Open cursors share the memory of one batch.
        let share = (batch / slices.len().max(1)).clamp(1, 4096);
        let mut cursors = slices
            .into_iter()
            .map(|s| Cursor::new(s, &self.schema, &cols, share, range))
            .collect::<Result<Vec<_>>>()?;
        let mut hot = hot.peekable();
        let mut items = Vec::new();
        loop {
            cursors.retain(|c| c.head().is_some());
            // Slices do not overlap in time, so one of them usually continues
            // with many rows of a series before another one is next.
            let mut next: Option<usize> = None;
            let mut limit: Option<Vec<u8>> = None;
            for (i, c) in cursors.iter().enumerate() {
                let key = &c.head().expect("open cursor").key;
                match next {
                    Some(n) if &cursors[n].head().expect("open cursor").key <= key => {
                        if limit.as_ref().is_none_or(|l| key < l) {
                            limit = Some(key.clone());
                        }
                    }
                    _ => {
                        limit = next.map(|n| cursors[n].head().expect("open cursor").key.clone());
                        next = Some(i);
                    }
                }
            }
            let Some(next) = next else {
                for (key, e) in hot.by_ref() {
                    items.push(Item::Hot(key, e));
                    if items.len() == batch {
                        flush(&mut items, emit)?;
                    }
                }
                break;
            };
            let cursor = &mut cursors[next];
            while let Some(row) = cursor.head() {
                if limit.as_ref().is_some_and(|l| &row.key > l) {
                    break;
                }
                match hot.peek() {
                    Some((key, _)) if key[..] <= row.key[..] => {
                        let same = key[..] == row.key[..];
                        let (key, e) = hot.next().expect("peeked key");
                        items.push(Item::Hot(key, e));
                        if same {
                            cursor.pop()?;
                        }
                    }
                    _ => items.extend(cursor.pop()?.map(Item::Cold)),
                }
                if items.len() == batch {
                    flush(&mut items, emit)?;
                }
            }
        }
        if !items.is_empty() {
            flush(&mut items, emit)?;
        }
        Ok(())
    }

    pub fn hash_into(&self, hash: &mut sha2::Sha256, scan: &Scan) -> Result<()> {
        use sha2::Digest;
        hash.update(rmp_serde::to_vec(&(&self.schema, self.last_write)).map_err(Error::internal)?);
        if self.purges != Purges::default() {
            hash.update(rmp_serde::to_vec(&self.purges).map_err(Error::internal)?);
        }
        for m in self.runs.values().flat_map(|r| r.uploads()) {
            hash.update(rmp_serde::to_vec(m).map_err(Error::internal)?);
        }
        for (&part, p) in &self.parts {
            let digests = if scan.reuse {
                let hours = p.replicated.get_or_init(Box::default);
                let wanted = std::array::from_fn(|h| hours[h].get().is_none());
                if wanted.contains(&true) {
                    let fresh = self.hash_hours(part, p, wanted, true, scan)?;
                    for (slot, digest) in hours.iter().zip(fresh) {
                        // Concurrent comparisons of one snapshot agree.
                        let _ = slot.set(digest);
                    }
                }
                std::array::from_fn(|h| *hours[h].get().unwrap())
            } else {
                self.hash_hours(part, p, [true; 24], true, scan)?
            };
            hash.update(rmp_serde::to_vec(&(part, digests)).map_err(Error::internal)?);
        }
        Ok(())
    }
    pub fn new(schema: Schema) -> Self {
        let indexes = Secondary::wanted(&schema);
        Self {
            indexes: indexes.into_iter().map(Secondary::new).collect(),
            widths: Arc::new(vec![0; schema.columns.len()]),
            schema: Arc::new(schema),
            parts: OrdMap::new(),
            runs: OrdMap::new(),
            directory: Default::default(),
            rows: 0,
            last_write: 0,
            measurements: Default::default(),
            purges: Default::default(),
        }
    }
    pub fn partitions(&self) -> usize {
        self.parts.len() + self.runs.len()
    }
    pub fn files(&self) -> impl Iterator<Item = &Arc<Block>> {
        // Several days can share one file.
        let mut seen = std::collections::HashSet::new();
        let joined = self.parts.values().flat_map(|p| p.cold.values());
        let joined = joined
            .filter(|s| s.meta.files.iter().any(cold::File::joined))
            .flat_map(|s| &s.blocks)
            .filter(move |b| seen.insert(Arc::as_ptr(b)));
        self.parts
            .values()
            .flat_map(|p| p.own_files().chain(&p.superseded))
            .chain(joined)
            .chain(self.runs.values().map(|r| &r.block))
    }
    pub(crate) fn segments(&self) -> impl Iterator<Item = SegmentInfo> {
        let blocks = self.parts.values().flat_map(|p| &p.blocks).map(|block| {
            SegmentInfo::native(&block.meta, "checkpoint", block.time_bounds(&self.schema))
        });
        let slices = || self.parts.values().flat_map(|p| p.cold.values());
        let mut joined = BTreeMap::<&str, (&Segment, i64, i64)>::new();
        for s in slices() {
            for f in s.meta.files.iter().filter(|f| f.joined()) {
                let all =
                    joined
                        .entry(&f.segment.hash)
                        .or_insert((&f.segment, s.meta.start, s.meta.end));
                (all.1, all.2) = (all.1.min(s.meta.start), all.2.max(s.meta.end));
            }
        }
        let joined = joined
            .into_values()
            .map(|(f, start, end)| SegmentInfo::native(f, "slice", Some((start, end))));
        let cold = slices().flat_map(|s| {
            let bounds = Some((s.meta.start, s.meta.end));
            let files = s.meta.files.iter().filter(|f| !f.joined());
            files.map(move |f| SegmentInfo::native(&f.segment, "slice", bounds))
        });
        blocks
            .chain(cold)
            .chain(joined)
            .chain(self.runs.values().map(|run| {
                SegmentInfo::native(
                    &run.meta.segment,
                    "bulk",
                    Some((run.meta.start, run.meta.end)),
                )
            }))
    }
    pub(crate) fn part_days(&self) -> Option<(i64, i64)> {
        Some((self.parts.get_min()?.0, self.parts.get_max()?.0))
    }
    /// Live rows in each daily partition of a time series.
    pub(crate) fn part_rows(
        &self,
        days: std::ops::RangeInclusive<i64>,
    ) -> impl Iterator<Item = (i64, u64)> {
        self.parts.range(days).map(|(&day, part)| (day, part.live))
    }
    /// A time with at least `need` live regular rows between it and the newest
    /// or oldest end of the range, from the minute index and the summaries of
    /// slices alone. Slices can make it wider than necessary.
    pub(crate) fn regular_bound(
        &self,
        start: i64,
        end: i64,
        mut need: usize,
        asc: bool,
    ) -> Option<i64> {
        let days = start.div_euclid(DAY)..=end.div_euclid(DAY);
        let mut parts = self.parts.range(days);
        while let Some((_, part)) = if asc { parts.next() } else { parts.next_back() } {
            let indexed = part.minutes.iter().map(|(&minute, keys)| {
                let live = keys
                    .iter()
                    .filter(|k| !matches!(part.index[*k].location, Location::Deleted))
                    .count();
                (minute, live, keys.len())
            });
            let mut minutes: Box<dyn DoubleEndedIterator<Item = (i64, usize)>> =
                if part.cold.is_empty() {
                    Box::new(indexed.map(|(minute, live, _)| (minute, live)))
                } else {
                    let mut all = BTreeMap::new();
                    for slice in part.slices(start, end) {
                        let stored = slice.minutes(&self.schema).ok()?.into_iter();
                        // Some rows of an incomplete minute may be deleted.
                        let whole = stored.filter(|m| m.0.saturating_mul(MINUTE) >= slice.from);
                        all.extend(whole.map(|(m, _, live)| (m, live as usize)));
                    }
                    for (minute, live, keys) in indexed {
                        // Each indexed key may replace a stored row.
                        let n = all.entry(minute).or_insert(0);
                        *n = n.saturating_sub(keys) + live;
                    }
                    Box::new(all.into_iter())
                };
            while let Some((minute, live)) = if asc {
                minutes.next()
            } else {
                minutes.next_back()
            } {
                let first = minute.saturating_mul(MINUTE);
                let last = first.saturating_add(MINUTE - 1);
                // A minute that is partly outside may have fewer rows.
                if first < start || last > end {
                    continue;
                }
                if live >= need {
                    return Some(if asc { last } else { first });
                }
                need -= live;
            }
        }
        None
    }
    /// The same for the rows that pass the tag predicates, from the key index
    /// and the summaries of slices alone. Days without such a series cost one
    /// test per series. Slices can make it wider than necessary.
    pub(crate) fn tagged_bound(
        &self,
        f: &Filter,
        mut need: usize,
        asc: bool,
        cancel: impl Fn() -> bool,
    ) -> Option<i64> {
        if f.start > f.end {
            return None;
        }
        let exact = f.series_range(&self.schema);
        let mut parts = self
            .parts
            .range(f.start.div_euclid(DAY)..=f.end.div_euclid(DAY));
        while let Some((_, part)) = if asc { parts.next() } else { parts.next_back() } {
            if cancel() {
                return None;
            }
            // An indexed point supersedes any stored version of its key.
            // Enough live keys alone prove a bound, even in a minute that
            // also has a slice. Keep any closer stored rows in the scan.
            if let Some((low, _)) = &exact {
                let prefix = &low[..low.len() - 8];
                if !f.matches_series(prefix) {
                    return None;
                }
                let mut live = part
                    .times(prefix, f.start, f.end)
                    .filter(|(_, e)| !e.deleted());
                let nth = need.saturating_sub(1);
                if let Some((key, _)) = if asc {
                    live.nth(nth)
                } else {
                    live.nth_back(nth)
                } {
                    let at = unsigned_time(key)?;
                    // A late correction far inside history could open the
                    // entire day. Let the summaries narrow that case below.
                    let near = if asc {
                        part.cold
                            .get_min()
                            .is_none_or(|(_, s)| at < s.meta.start.saturating_add(MINUTE))
                    } else {
                        part.cold
                            .get_max()
                            .is_none_or(|(_, s)| at > s.meta.end.saturating_sub(MINUTE))
                    };
                    if near {
                        return Some(at);
                    }
                }
            }
            // Groups of stored rows count with the end of theirs that is
            // farther away. Some of their rows may be deleted or replaced.
            let mut groups = vec![];
            let mut doubtful = 0;
            for slice in part.slices(f.start, f.end) {
                let (steps, deleted) = slice
                    .steps(&self.schema, f, |prefix| {
                        doubtful += part.times(prefix, slice.meta.start, slice.meta.end).count();
                    })
                    .ok()?;
                doubtful += deleted;
                groups.extend(
                    steps
                        .into_iter()
                        .map(|(first, last, rows)| (if asc { last } else { first }, rows)),
                );
            }
            let enough = need.saturating_add(doubtful);
            let mut times = vec![];
            for prefix in part.series.iter().filter(|p| f.matches_series(p)) {
                let mut keys = part.times(prefix, f.start, f.end);
                // No series contributes more rows than this to the result.
                let mut left = enough;
                while left > 0
                    && let Some((key, entry)) = if asc { keys.next() } else { keys.next_back() }
                {
                    if !matches!(entry.location, Location::Deleted) {
                        times.extend(unsigned_time(key));
                        left -= 1;
                    }
                }
            }
            if !groups.is_empty() {
                groups.extend(times.into_iter().map(|t| (t, 1)));
                groups.sort_unstable_by_key(|(t, _)| *t);
                if !asc {
                    groups.reverse();
                }
                let mut found = 0;
                for (at, rows) in groups {
                    found += rows;
                    if found >= enough {
                        return Some(at);
                    }
                }
                need -= found.saturating_sub(doubtful);
                continue;
            }
            if times.len() >= need {
                let at = if asc { need - 1 } else { times.len() - need };
                return Some(*times.select_nth_unstable(at).1);
            }
            need -= times.len();
        }
        None
    }
    pub fn bytes(&self) -> u64 {
        self.files().map(|b| b.meta.size).sum()
    }
    pub fn columns(&self) -> Vec<usize> {
        (0..self.schema.columns.len()).collect()
    }
    fn entry(&self, k: &Key) -> Option<&Entry> {
        self.parts.get(&k.partition)?.index.get(k.bytes.as_slice())
    }
    /// Look up the given keys in slices, except those with a newer entry in the
    /// index. One call for all keys of a change shares the decoded pages.
    pub(crate) fn prior<'a>(&self, keys: impl IntoIterator<Item = &'a Key>) -> Result<Prior> {
        let mut found = BTreeMap::new();
        if !self.schema.series {
            return Ok(Prior(found));
        }
        let mut wanted = BTreeMap::<(i64, i64), BTreeMap<&[u8], &Key>>::new();
        for k in keys {
            if let Some(part) = self.parts.get(&k.partition)
                && !part.cold.is_empty()
                && let Some(slice) = unsigned_time(&k.bytes).and_then(|t| part.slice(t))
                && !part.index.contains_key(k.bytes.as_slice())
            {
                wanted
                    .entry((k.partition, slice.meta.start))
                    .or_default()
                    .insert(&k.bytes, k);
            }
        }
        for ((day, start), keys) in wanted {
            let slice = &self.parts[&day].cold[&start];
            let bytes = keys.keys().copied().collect::<Vec<_>>();
            let rows = slice.find(&self.schema, &bytes).map_err(Error::storage)?;
            for (key, row) in keys.into_values().zip(rows) {
                let Some(row) = row else { continue };
                let location = if row.deleted {
                    Location::Deleted
                } else {
                    Location::Disk(row.block, row.offset)
                };
                let version = row.version;
                found.insert(key.clone(), Entry { version, location });
            }
        }
        Ok(Prior(found))
    }
    fn known<'a>(&'a self, prior: &'a Prior, k: &Key) -> Option<&'a Entry> {
        self.entry(k).or_else(|| prior.0.get(k))
    }
    /// The version of a key that `prior` was asked for.
    pub(crate) fn version_with(&self, prior: &Prior, k: &Key) -> u64 {
        self.known(prior, k).map_or(0, |e| e.version)
    }
    pub(crate) fn exists_with(&self, prior: &Prior, k: &Key) -> bool {
        self.known(prior, k)
            .is_some_and(|e| !matches!(e.location, Location::Deleted))
    }
    /// Whether a key exists, unless only the files of a slice can tell.
    pub(crate) fn indexed(&self, k: &Key) -> Option<bool> {
        if let Some(e) = self.entry(k) {
            return Some(!matches!(e.location, Location::Deleted));
        }
        let part = self.parts.get(&k.partition);
        let stored = part
            .filter(|p| !p.cold.is_empty())
            .and_then(|p| p.slice(unsigned_time(&k.bytes)?));
        stored.is_none().then_some(false)
    }
    pub fn version(&self, k: &Key) -> Result<u64> {
        Ok(self.version_with(&self.prior([k])?, k))
    }
    pub fn exists(&self, k: &Key) -> Result<bool> {
        Ok(self.exists_with(&self.prior([k])?, k))
    }
    pub fn get(&self, k: &Key) -> Result<Option<Row>> {
        let prior = self.prior([k])?;
        let Some(e) = self.known(&prior, k) else {
            return Ok(None);
        };
        if matches!(e.location, Location::Deleted) {
            return Ok(None);
        }
        Ok(materialize(&self.schema, std::iter::once(e), &self.columns())?.pop())
    }
    /// The complete rows of several keys, or none for those that do not exist.
    pub(crate) fn get_many(&self, keys: &[&Key]) -> Result<Vec<Option<Row>>> {
        let mut out = vec![None; keys.len()];
        let prior = self.prior(keys.iter().copied())?;
        let found = keys
            .iter()
            .enumerate()
            .filter_map(|(i, k)| Some((i, self.known(&prior, k)?)))
            .filter(|(_, e)| !matches!(e.location, Location::Deleted))
            .collect::<Vec<_>>();
        let cols = self.columns();
        for chunk in found.chunks(self.batch_size(&cols)) {
            let rows = materialize(&self.schema, chunk.iter().map(|(_, e)| *e), &cols)?;
            for ((i, _), row) in chunk.iter().zip(rows) {
                out[*i] = Some(row);
            }
        }
        Ok(out)
    }
    /// Fetch projected cells for known live points while sharing file and page
    /// decoding between keys. The caller has already checked their presence
    /// on this pinned table. A missing row indicates an inconsistent index.
    pub(crate) fn project_keys(
        &self,
        keys: &[Key],
        cols: &[usize],
        mut emit: impl FnMut(&Key, Row) -> Result<()>,
    ) -> Result<()> {
        for batch in keys.chunks(self.batch_size(cols)) {
            let prior = self.prior(batch)?;
            let entries = batch
                .iter()
                .map(|k| {
                    self.known(&prior, k)
                        .ok_or_else(|| Error::internal("indexed row missing"))
                })
                .collect::<Result<Vec<_>>>()?;
            let rows = materialize(&self.schema, entries.into_iter(), cols)?;
            for (key, row) in batch.iter().zip(rows) {
                if row.len() != cols.len() {
                    return Err(Error::internal("indexed row incomplete"));
                }
                emit(key, row)?;
            }
        }
        Ok(())
    }
    pub fn put(&mut self, k: &Key, row: Option<Arc<Row>>, version: u64) -> Result<()> {
        let prior = self.prior([k])?;
        self.put_with(&prior, k, row, version, None);
        Ok(())
    }
    /// Store a version of a key that `prior` was asked for. An observation
    /// names the fields it changes.
    pub(crate) fn put_with(
        &mut self,
        prior: &Prior,
        k: &Key,
        row: Option<Arc<Row>>,
        version: u64,
        fields: Option<&[usize]>,
    ) {
        if self.widths.len() < self.schema.columns.len() {
            Arc::make_mut(&mut self.widths).resize(self.schema.columns.len(), 0);
        }
        if let Some(row) = &row {
            for (i, v) in row.iter().enumerate() {
                let size = v.payload();
                if size > self.widths[i] {
                    Arc::make_mut(&mut self.widths)[i] = size;
                }
            }
        }
        if let Some(row) = &row {
            self.learn_row(row);
        }
        let p = Arc::make_mut(self.parts.entry(k.partition).or_default());
        let indexed = p.index.get_key_value(k.bytes.as_slice());
        let key = indexed
            .map(|(key, _)| key.clone())
            .unwrap_or_else(|| SharedKey::from(k.bytes.as_slice()));
        let new_key = indexed.is_none();
        let existing = indexed.map(|(_, e)| e).or_else(|| prior.0.get(k));
        let present = existing.is_some_and(|e| !matches!(e.location, Location::Deleted));
        let patch = if let (Some(fields), Some(row), Some(prior)) = (fields, &row, existing) {
            let base = match &prior.location {
                Location::Disk(file, offset)
                    if row
                        .iter()
                        .enumerate()
                        .any(|(i, v)| !fields.contains(&i) && v.payload() >= 1024) =>
                {
                    Some(PatchedRow {
                        file: file.clone(),
                        offset: *offset,
                        cells: Default::default(),
                    })
                }
                Location::Patched(p) => Some((**p).clone()),
                _ => None,
            };
            base.map(|mut p| {
                for &i in fields {
                    p.cells.insert(i, row[i].clone());
                }
                for (i, c) in self.schema.columns.iter().enumerate() {
                    if c.generated
                        .as_ref()
                        .is_some_and(|g| fields.contains(&g.source))
                    {
                        p.cells.insert(i, row[i].clone());
                    }
                }
                Location::Patched(Arc::new(p))
            })
        } else {
            None
        };
        let time = if self.schema.series && (new_key || p.proven()) {
            unsigned_time(&key)
        } else {
            None
        };
        p.invalidate_proof(time);
        if new_key {
            p.bytes += weight(&key);
            if let Some(ts) = time {
                p.record_time(&key, ts);
            }
        }
        for index in &mut self.indexes {
            // The values were checked when the row was prepared.
            if let Err(e) = index.put(&self.schema, &key, row.as_deref()) {
                tracing::error!("index of {}: {e}", self.schema.name);
            }
        }
        let live = u64::from(row.is_some());
        self.rows = self.rows + live - u64::from(present);
        p.live = p.live + live - u64::from(present);
        p.index.insert(
            key.clone(),
            Entry {
                version,
                location: patch.unwrap_or_else(|| row.map_or(Location::Deleted, Location::Pending)),
            },
        );
        p.dirty.insert(key);
        self.last_write = version;
    }
    /// Bring the secondary indexes in line with the schema.
    pub(crate) fn reindex(&mut self) -> Result<()> {
        if self.schema.series {
            return Ok(());
        }
        let mut old = std::mem::take(&mut self.indexes);
        let mut missing = vec![];
        for order in Secondary::wanted(&self.schema) {
            match old.iter().position(|i| i.order == order) {
                Some(i) => self.indexes.push(old.swap_remove(i)),
                None => {
                    missing.push(self.indexes.len());
                    self.indexes.push(Secondary::new(order));
                }
            }
        }
        let Some(part) = self.parts.get(&0).filter(|_| !missing.is_empty()) else {
            return Ok(());
        };
        let mut cols = vec![];
        for &i in &missing {
            match &self.indexes[i].order {
                Order::Columns(c) => cols.extend(c),
                Order::Reference(c) => cols.push(*c),
            }
        }
        cols.sort_unstable();
        cols.dedup();
        let live = part
            .index
            .iter()
            .filter(|(_, e)| !matches!(e.location, Location::Deleted))
            .collect::<Vec<_>>();
        for chunk in live.chunks(self.batch_size(&cols)) {
            let rows = materialize(&self.schema, chunk.iter().map(|(_, e)| *e), &cols)?;
            for ((key, _), values) in chunk.iter().zip(rows) {
                let mut row = vec![Value::Null; self.schema.columns.len()];
                for (&i, v) in cols.iter().zip(values) {
                    row[i] = v;
                }
                for &i in &missing {
                    self.indexes[i].put(&self.schema, key, Some(&row))?;
                }
            }
        }
        Ok(())
    }
    /// The largest number in a column that alone is the primary key.
    pub(crate) fn largest_key(&self, column: usize) -> Option<i64> {
        let s = &self.schema;
        let number = matches!(
            s.columns[column].kind,
            crate::value::Kind::I32 | crate::value::Kind::I64
        );
        if s.series || !number || s.primary != [column] {
            return None;
        }
        let index = &self.parts.get(&0)?.index;
        let (key, _) = index.iter().rev().find(|(_, e)| !e.deleted())?;
        // Integers are encoded like times.
        unsigned_time(key)
    }
    /// Memory of all keys and indexes of an ordinary table. It has no limit of
    /// its own, unlike that of time series.
    pub(crate) fn key_memory(&self) -> usize {
        if self.schema.series {
            return 0;
        }
        let keys: usize = self.parts.values().map(|p| p.bytes).sum();
        keys + self.indexes.iter().map(Secondary::memory).sum::<usize>()
    }
    pub(crate) fn orders(&self) -> Vec<Order> {
        self.indexes.iter().map(|i| i.order.clone()).collect()
    }
    /// Keys of an ordinary table in the order of the chosen index.
    pub(crate) fn keys_in<'a>(
        &'a self,
        access: &'a Access,
    ) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        match access.index {
            Some(i) => {
                let index = &self.indexes[i];
                Box::new(access.spans.iter().flat_map(|s| index.range(s)))
            }
            None => {
                let part = self.parts.get(&0).into_iter();
                Box::new(part.flat_map(|p| {
                    let spans = access.spans.iter().filter(|s| !s.is_empty());
                    spans
                        .flat_map(|s| p.index.range::<_, [u8]>(s.bounds()))
                        .filter(|(_, e)| !matches!(e.location, Location::Deleted))
                        .map(|(k, _)| &k[..])
                }))
            }
        }
    }
    /// The same keys in the order of the primary key, without sorting them.
    pub(crate) fn keys_by_primary<'a>(
        &'a self,
        access: &'a Access,
    ) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        match access.index {
            Some(i) => Box::new(self.indexes[i].by_primary(&access.spans)),
            None => self.keys_in(access),
        }
    }
    /// Cells of live rows of an ordinary table by their keys.
    pub(crate) fn read_keys(&self, keys: &[&[u8]], cols: &[usize]) -> Result<Vec<Row>> {
        let Some(part) = self.parts.get(&0) else {
            return Ok(vec![]);
        };
        let entries = keys
            .iter()
            .filter_map(|k| part.index.get(*k))
            .filter(|e| !matches!(e.location, Location::Deleted));
        materialize(&self.schema, entries, cols)
    }
    /// Keys that the rows of this table point to with a foreign key.
    pub(crate) fn references(&self, column: usize) -> impl Iterator<Item = &[u8]> {
        self.indexes
            .iter()
            .filter(move |i| i.order == Order::Reference(column))
            .flat_map(Secondary::values)
    }
    /// Keys of the rows whose foreign key in this column points to a key.
    pub(crate) fn referrers(&self, column: usize, parent: &Key) -> Vec<Key> {
        let span = Span::prefix(parent.bytes.clone());
        self.indexes
            .iter()
            .filter(|i| i.order == Order::Reference(column))
            .flat_map(|i| i.range(&span))
            .map(|k| Key {
                partition: 0,
                bytes: k.to_vec(),
            })
            .collect()
    }
    fn learn_row(&mut self, row: &Row) {
        let Some(m) = self.schema.measurement() else {
            return;
        };
        let Some(name) = row[m].text() else { return };
        let known = self.measurements.get(name);
        let new = |i: usize| {
            row[i] != Value::Null
                && i != m
                && self.schema.columns[i].role != Role::Time
                && known.is_none_or(|k| !k.contains(&(i as u16)))
        };
        if known.is_some() && !(0..row.len()).any(new) {
            return;
        }
        let used = (0..row.len()).filter(|&i| new(i)).map(|i| i as u16);
        let used = used.collect::<BTreeSet<_>>();
        self.learn(&BTreeMap::from([(name.to_owned(), used)]));
    }
    pub(crate) fn learn(&mut self, seen: &BTreeMap<String, BTreeSet<u16>>) {
        for (name, used) in seen {
            let known = self.measurements.entry(name.clone()).or_default();
            if !used.is_subset(known) {
                Arc::make_mut(known).extend(used);
            }
        }
    }
    /// Resolve latest versions in key order before evaluating mutable fields.
    /// Returning false from the visitor stops the scan without opening more files.
    pub(crate) fn visit_regular(
        &self,
        filter: &Filter,
        cols: &[usize],
        mut emit: impl FnMut(Vec<Row>) -> Result<bool>,
    ) -> Result<()> {
        if cols.iter().any(|&i| i >= self.schema.columns.len()) {
            return Err(Error::internal("bad projection"));
        }
        // All query adapters retain the original predicate. Bypass the
        // complete pushdown in comparison tests so a wrong key filter cannot
        // make an equally wrong indexed and reference result look correct.
        #[cfg(feature = "test-controls")]
        let filter = if crate::scan_stats::forced() {
            &Filter::default()
        } else {
            filter
        };
        if let Some(key) = &filter.key {
            let prior = self.prior([key])?;
            let e = self.known(&prior, key).filter(|e| {
                !matches!(e.location, Location::Deleted)
                    && (!self.schema.series || filter.matches(&key.bytes))
            });
            #[cfg(feature = "test-controls")]
            crate::scan_stats::tally(self.schema.series, 1, usize::from(e.is_some()));
            if let Some(e) = e {
                emit(materialize(&self.schema, std::iter::once(e), cols)?)?;
            }
            return Ok(());
        }
        if let Some(access) = &filter.access {
            let mut keys = self.keys_in(access).collect::<Vec<_>>();
            keys.sort_unstable();
            for chunk in keys.chunks(self.batch_size(cols)) {
                let rows = self.read_keys(chunk, cols)?;
                #[cfg(feature = "test-controls")]
                crate::scan_stats::tally(false, chunk.len(), rows.len());
                if !rows.is_empty() && !emit(rows)? {
                    break;
                }
            }
            return Ok(());
        }
        if filter.start > filter.end {
            return Ok(());
        }
        let (min, max, bounds) = if self.schema.series {
            (
                filter.start.div_euclid(DAY),
                filter.end.div_euclid(DAY),
                filter.series_range(&self.schema),
            )
        } else {
            (0, 0, None)
        };
        // Group the selected offsets by immutable file to avoid rereading a
        // row group in small slices. Document projections have a lower cap.
        let batch = self.batch_size(cols);
        for (&day, part) in self.parts.range(min..=max) {
            for slice in part.slices(filter.start, filter.end) {
                let hidden = |prefix: &[u8]| {
                    part.times(prefix, slice.meta.start, slice.meta.end)
                        .filter_map(|(k, _)| unsigned_time(k))
                        .collect::<Vec<_>>()
                };
                let hidden = part.changed(slice).then_some(&hidden as &cold::Hidden<'_>);
                if !slice.visit(&self.schema, filter, cols, batch, hidden, &mut emit)? {
                    return Ok(());
                }
            }
            let low = filter.start.div_euclid(MINUTE).max(day * 1440);
            let high = filter.end.div_euclid(MINUTE).min(day * 1440 + 1439);
            let narrow = self.schema.series && (high - low + 1) * 2 < part.minutes.len() as i64;
            let by_series = self.schema.series
                && bounds.is_none()
                && filter.by_tag()
                && part.few_series(narrow.then_some(low..=high));
            let range: Box<dyn Iterator<Item = (&SharedKey, &Entry)> + '_> =
                if let Some((a, b)) = &bounds {
                    Box::new(part.index.range::<_, [u8]>((
                        std::ops::Bound::Included(a.as_slice()),
                        std::ops::Bound::Included(b.as_slice()),
                    )))
                } else if narrow && !by_series {
                    // A small time window over many machines touches only
                    // minute buckets in range, independent of total series count.
                    Box::new(
                        part.minutes
                            .range(low..=high)
                            .flat_map(|(_, m)| m.iter())
                            .map(|k| (k, &part.index[k])),
                    )
                } else if by_series {
                    // Evaluate a group predicate once per distinct series,
                    // then look up only its requested interval in key order.
                    Box::new(
                        part.series
                            .iter()
                            .filter(|prefix| filter.matches_series(prefix))
                            .flat_map(|prefix| part.times(prefix, filter.start, filter.end)),
                    )
                } else {
                    Box::new(part.index.iter())
                };
            let mut selected = Vec::with_capacity(batch.min(part.index.len()));
            #[cfg(feature = "test-controls")]
            let mut examined = 0;
            let flush = |selected: &mut Vec<&Entry>,
                         emit: &mut dyn FnMut(Vec<Row>) -> Result<bool>|
             -> Result<bool> {
                if selected.is_empty() {
                    return Ok(true);
                }
                let out = materialize(&self.schema, selected.drain(..), cols)?;
                #[cfg(feature = "test-controls")]
                crate::scan_stats::tally(self.schema.series, 0, out.len());
                if out.is_empty() { Ok(true) } else { emit(out) }
            };
            for (key, entry) in range {
                #[cfg(feature = "test-controls")]
                {
                    examined += 1;
                }
                if matches!(entry.location, Location::Deleted) {
                    continue;
                }
                if self.schema.series && !by_series && !filter.matches(key) {
                    continue;
                }
                selected.push(entry);
                if selected.len() == batch && !flush(&mut selected, &mut emit)? {
                    #[cfg(feature = "test-controls")]
                    crate::scan_stats::tally(self.schema.series, examined, 0);
                    return Ok(());
                }
            }
            #[cfg(feature = "test-controls")]
            crate::scan_stats::tally(self.schema.series, examined, 0);
            if !flush(&mut selected, &mut emit)? {
                break;
            }
        }
        Ok(())
    }
    pub(crate) fn batch_size(&self, cols: &[usize]) -> usize {
        let bytes = cols.iter().fold(0usize, |total, i| {
            total
                .saturating_add(std::mem::size_of::<Value>())
                .saturating_add(self.widths.get(*i).copied().unwrap_or(0))
        });
        // Avoid re-decoding a whole page per 128 small documents, yet keep
        // at most 12 MiB of projected cell payload per materialized batch.
        ((12 << 20) / bytes.max(1)).clamp(1, 16384)
    }
    #[cfg(feature = "test-controls")]
    pub fn index_bytes(&self) -> u64 {
        // Payload of the logical maps. Allocator and B-tree nodes are reported
        // via whole-process working set in the load tests.
        self.parts
            .values()
            .map(|p| {
                let primary = p
                    .index
                    .keys()
                    .map(|k| {
                        k.len()
                            + std::mem::size_of::<(SharedKey, Entry)>()
                            + 2 * std::mem::size_of::<usize>()
                    })
                    .sum::<usize>();
                let pointers = p.minutes.values().map(|m| m.len()).sum::<usize>() + p.dirty.len();
                let series = p
                    .series
                    .iter()
                    .map(|k| {
                        k.len()
                            + std::mem::size_of::<SharedKey>()
                            + 2 * std::mem::size_of::<usize>()
                    })
                    .sum::<usize>();
                (primary + series + pointers * std::mem::size_of::<SharedKey>()) as u64
            })
            .sum()
    }
    pub fn scan(&self, filter: &Filter, columns: &[usize]) -> Result<Vec<Row>> {
        let mut out = vec![];
        self.visit(filter, columns, |rows| {
            out.extend(rows);
            Ok(true)
        })?;
        Ok(out)
    }
    pub fn image(&self) -> TableImage {
        TableImage {
            runs: self
                .runs
                .values()
                .filter(|r| r.merged().is_none())
                .map(|r| r.meta.clone())
                .collect(),
            merged: self.runs.values().filter_map(|r| r.merged()).collect(),
            schema: self.schema.clone(),
            widths: self.widths.clone(),
            last_write: self.last_write,
            measurements: self.measurements.clone(),
            parts: self
                .parts
                .iter()
                .map(|(k, p)| (*k, p.blocks.iter().map(|b| b.meta.clone()).collect()))
                .collect(),
            cold: self
                .parts
                .iter()
                .filter(|(_, p)| !p.cold.is_empty())
                .map(|(&day, p)| {
                    let slices = p.cold.values().map(|s| s.meta.clone()).collect();
                    let live = p.live;
                    (day, cold::Day { live, slices })
                })
                .collect(),
            purges: self.purges.clone(),
        }
    }
    pub fn load(
        image: &TableImage,
        height: u64,
        verify: &(dyn Fn(&Segment) -> Result<PathBuf> + Sync),
    ) -> Result<Self> {
        use rayon::prelude::*;
        let mut table = Self::shell(image)?;
        let joined = image.joined(verify)?;
        let parts = image
            .parts
            .keys()
            .collect::<Vec<_>>()
            .into_par_iter()
            .map(|&day| Ok((day, table.load_part(image, day, height, &joined, verify)?)))
            .collect::<Result<Vec<_>>>()?;
        for (day, part) in parts {
            table.add_part(day, part);
        }
        table.load_runs(image, height, verify)?;
        table.reindex()?;
        Ok(table)
    }
    /// The table of an image without any rows.
    pub(crate) fn shell(image: &TableImage) -> Result<Self> {
        let mut s = (*image.schema).clone();
        s.validate()?;
        let mut table = Self::new(s);
        // Built once all rows are there, and only from the current ones.
        table.indexes.clear();
        table.last_write = image.last_write;
        table.measurements = image.measurements.clone();
        table.purges = image.purges.clone();
        if !image.purges.0.is_sorted_by(|a, b| a.0 > b.0 && a.1 < b.1) {
            return Err(Error::internal("invalid deletions in manifest"));
        }
        if image.widths.len() > table.schema.columns.len() {
            return Err(Error::internal("too many column widths in manifest"));
        }
        table.widths = image.widths.clone();
        if table.widths.is_empty() {
            // Legacy images have no width hints. Use a conservative cap.
            table.widths = Arc::new(
                table
                    .schema
                    .columns
                    .iter()
                    .map(|c| {
                        if c.kind.document() || c.kind == crate::value::Kind::Text {
                            1 << 20
                        } else {
                            0
                        }
                    })
                    .collect(),
            );
        }
        if image.cold.keys().any(|day| !image.parts.contains_key(day))
            || (!image.cold.is_empty() && !table.schema.series)
        {
            return Err(Error::internal("invalid time slices in manifest"));
        }
        Ok(table)
    }
    pub(crate) fn add_part(&mut self, day: i64, part: LoadedPart) {
        self.rows += part.0.live;
        self.parts.insert(day, Arc::new(part.0));
    }
    pub(crate) fn load_part(
        &self,
        image: &TableImage,
        day: i64,
        height: u64,
        joined: &HashMap<String, Arc<Block>>,
        verify: &(dyn Fn(&Segment) -> Result<PathBuf> + Sync),
    ) -> Result<LoadedPart> {
        let mut p = Partition::default();
        let stored = image.cold.get(&day);
        for meta in stored.iter().flat_map(|d| &d.slices) {
            if p.cold.values().any(|s| s.meta.end >= meta.start) {
                return Err(Error::internal("overlapping time slices"));
            }
            let mut slice = Slice::load(meta, day, height, joined, verify)?;
            if let Some(end) = self.purges.end(meta.height) {
                slice = slice.cut(end);
            }
            p.cold.insert(meta.start, Arc::new(slice));
        }
        // Later segments supersede earlier ones, so index them in order.
        for meta in image.parts.get(&day).into_iter().flatten() {
            let b = Block::verified_block(verify(meta)?, meta.clone())?;
            b.index(&self.schema, |key, version, deleted, offset| {
                let ts = unsigned_time(&key).filter(|_| self.schema.series);
                if self.schema.series && ts.is_none_or(|v| v.div_euclid(DAY) != day) {
                    return Err(Error::internal("bad time partition"));
                }
                // A file can keep rows that have since moved to a slice.
                if version > 0
                    && let Some(slice) = ts.and_then(|t| p.slice(t))
                    && version <= slice.meta.height
                {
                    return Ok(());
                }
                if version > 0 && ts.is_some_and(|t| version <= self.purges.height(t)) {
                    return Ok(());
                }
                let known = p.index.get(key.as_slice()).map(|v| v.version);
                // Tombstones are written again when their file goes away. This
                // happens beside slices, which a deletion by time can remove.
                let once = p.cold.is_empty() && self.purges.0.is_empty();
                if version == 0
                    || version > height
                    || known.is_some_and(|v| v > version || (v == version && (once || !deleted)))
                {
                    return Err(Error::internal("out of order or invalid key revision"));
                }
                let location = if deleted {
                    Location::Deleted
                } else {
                    Location::Disk(b.clone(), offset)
                };
                let key = SharedKey::from(key);
                if known.is_none() {
                    p.bytes += weight(&key);
                    if let Some(ts) = ts {
                        p.record_time(&key, ts);
                    }
                }
                p.index.insert(key, Entry { version, location });
                Ok(())
            })?;
            p.blocks.push(b);
        }
        p.live = match stored {
            Some(day) => day.live,
            None => p
                .index
                .values()
                .filter(|v| !matches!(v.location, Location::Deleted))
                .count() as u64,
        };
        Ok(LoadedPart(p))
    }
    pub(crate) fn load_runs(
        &mut self,
        image: &TableImage,
        height: u64,
        verify: &(dyn Fn(&Segment) -> Result<PathBuf> + Sync),
    ) -> Result<()> {
        use rayon::prelude::*;
        let merged = image.merged.iter().flat_map(|r| &r.uploads);
        if image
            .runs
            .iter()
            .chain(merged)
            .any(|r| r.version == 0 || r.version > image.last_write || r.version > height)
        {
            return Err(Error::internal("bad segment version"));
        }
        let blocks = image
            .runs
            .par_iter()
            .map(|r| Block::verified_block(verify(&r.segment)?, r.segment.clone()))
            .collect::<Result<Vec<_>>>()?;
        let files = image
            .merged
            .par_iter()
            .map(|r| Block::verified_block(verify(&r.segment)?, r.segment.clone()))
            .collect::<Result<Vec<_>>>()?;
        for (r, block) in image.runs.iter().zip(blocks) {
            self.attach(r.clone(), block)?;
        }
        for (r, block) in image.merged.iter().zip(files) {
            self.attach_merged(r, block)?;
        }
        self.last_write = image.last_write;
        Ok(())
    }
    pub(crate) fn occupied(&self, start: i64, end: i64) -> Result<bool> {
        for p in self
            .parts
            .range(start.div_euclid(DAY)..=end.div_euclid(DAY))
            .map(|(_, p)| p)
        {
            let within =
                |k: &SharedKey| unsigned_time(k).is_some_and(|t| (start..=end).contains(&t));
            if p.index.keys().any(within) {
                return Ok(true);
            }
            for slice in p.slices(start, end) {
                if slice
                    .occupied(&self.schema, start, end)
                    .map_err(Error::storage)?
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    /// Estimated memory of the key index, for time series only. The rows of
    /// ordinary tables always stay indexed.
    pub(crate) fn index_size(&self) -> usize {
        if !self.schema.series {
            return 0;
        }
        self.parts.values().map(|p| p.bytes).sum()
    }
    pub(crate) fn has_slices(&self) -> bool {
        self.schema.series && self.parts.values().any(|p| !p.cold.is_empty())
    }
    /// Whether loading has replaced files that the manifest still names.
    pub(crate) fn converted(&self) -> bool {
        self.parts.values().any(|p| !p.superseded.is_empty())
    }
    /// Files and rows of all slices, and their number.
    pub(crate) fn slice_totals(&self) -> (u64, u64) {
        let slices = self.parts.values().flat_map(|p| p.cold.values());
        slices.fold((0, 0), |(n, rows), s| (n + 1, rows + s.meta.rows))
    }
    pub(crate) fn days(&self) -> impl Iterator<Item = i64> {
        self.parts.keys().copied()
    }
    /// Indexed minutes of a day outside of its slices, oldest first, and their
    /// index memory.
    pub(crate) fn hot_minutes(&self, day: i64) -> Vec<(i64, usize)> {
        let Some(p) = self.parts.get(&day) else {
            return vec![];
        };
        let average = p.average();
        let mut cold = p.cold.values().peekable();
        p.minutes
            .iter()
            .filter(|&(&minute, _)| {
                let start = minute.saturating_mul(MINUTE);
                while cold.next_if(|s| s.meta.end < start).is_some() {}
                !cold.peek().is_some_and(|s| s.covers(start))
            })
            .map(|(&minute, keys)| (minute, keys.len() * average))
            .collect()
    }
    /// The oldest indexed ranges of a day outside of its slices, each of about
    /// `target` bytes of index memory, until they add up to `need`. Minutes
    /// after `last` stay in the index.
    pub(crate) fn hot_ranges(
        &self,
        day: i64,
        last: i64,
        need: usize,
        target: usize,
    ) -> Vec<((i64, i64), usize)> {
        let mut out = vec![];
        let Some(p) = self.parts.get(&day).filter(|p| !p.minutes.is_empty()) else {
            return out;
        };
        let average = p.average();
        let mut open: Option<(i64, i64, usize)> = None;
        let mut total = 0;
        let close = |open: &mut Option<(i64, i64, usize)>, out: &mut Vec<_>| {
            if let Some((first, last, bytes)) = open.take() {
                let end = last.saturating_mul(MINUTE).saturating_add(MINUTE - 1);
                out.push(((first.saturating_mul(MINUTE), end), bytes));
            }
        };
        let mut cold = p.cold.values().peekable();
        for (&minute, keys) in &p.minutes {
            let start = minute.saturating_mul(MINUTE);
            // A range must not reach across an existing slice.
            while cold.next_if(|s| s.meta.end < start).is_some() {
                close(&mut open, &mut out);
            }
            if cold.peek().is_some_and(|s| s.covers(start)) {
                close(&mut open, &mut out);
                continue;
            }
            if total >= need || minute > last {
                break;
            }
            let bytes = keys.len() * average;
            total += bytes;
            let current = open.get_or_insert((minute, minute, 0));
            current.1 = minute;
            current.2 += bytes;
            if current.2 >= target {
                close(&mut open, &mut out);
            }
        }
        close(&mut open, &mut out);
        out
    }
    /// Slices with rows that have changed since, and the index memory of those.
    pub(crate) fn changed_ranges(
        &self,
        day: i64,
        include_appends: bool,
    ) -> Vec<((i64, i64), usize)> {
        let Some(p) = self.parts.get(&day) else {
            return vec![];
        };
        let average = p.average();
        p.cold
            .values()
            // Appends past the last stored point cannot replace a row.
            // They still need a rewrite when the index reaches its high mark.
            .filter(|s| include_appends || p.first_indexed.is_some_and(|t| t <= s.latest))
            .filter_map(|s| {
                let (start, end) = (s.meta.start, s.meta.end);
                let range = start.div_euclid(MINUTE)..=end.div_euclid(MINUTE);
                let keys: usize = p.minutes.range(range).map(|(_, m)| m.len()).sum();
                (keys > 0).then_some(((start, end), keys * average))
            })
            .collect()
    }
    /// A range of neighbouring slices worth combining. A row takes part in few
    /// merges because no slice may dominate the others. A finished day ends up
    /// in one slice, with small leftovers once it has been quiet for long.
    pub(crate) fn merge_range(&self, day: i64, today: i64, now: SystemTime) -> Option<(i64, i64)> {
        const FAN: usize = 8;
        let slices = self.parts.get(&day)?.cold.values().collect::<Vec<_>>();
        let range = |s: &[&Arc<Slice>]| (s[0].meta.start, s[s.len() - 1].meta.end);
        let size = |s: &[&Arc<Slice>]| {
            let rows = s.iter().map(|s| s.meta.rows);
            (rows.clone().max().unwrap_or(0), rows.sum::<u64>())
        };
        if let Some(group) = slices.windows(FAN).find(|w| {
            let (largest, total) = size(w);
            largest * 2 <= total
        }) {
            return Some(range(group));
        }
        if day >= today {
            return None;
        }
        let part = &self.parts[&day];
        if self.schema.extras.monthly {
            // The file for the month takes days that are one slice. A few late
            // points wait longer, because each time writes the day again.
            let (largest, total) = size(&slices);
            let rows = total + part.index.len() as u64;
            let wait = if largest > rows / 10 * 9 {
                LEFTOVER
            } else {
                SETTLE
            };
            let open = slices.len() > 1 || !part.index.is_empty();
            return (open && part.dirty.is_empty() && part.quiet(now) >= wait)
                .then(|| part.range())?;
        }
        if slices.is_empty() {
            return None;
        }
        let age = part
            .cold_files()
            .chain(&part.blocks)
            .map(|b| b.modified().and_then(|time| now.duration_since(time).ok()))
            .min()
            .flatten()?;
        let (largest, total) = size(&slices);
        if slices.len() > 1 && largest <= total / 10 * 9 && age >= SETTLE {
            return Some(range(&slices));
        }
        // Small slices and checkpoint files that are left beside a large slice.
        let left = slices.len() > 1 || !part.blocks.is_empty();
        let rows = total + part.index.len() as u64;
        (left && rows <= LEFTOVER_ROWS && age >= LEFTOVER && part.dirty.is_empty())
            .then(|| part.range())?
    }
    /// Finished days of one month that should share a file. New ones join the
    /// last file until it is full. Files that late points have left with many
    /// unused rows are written again as well.
    pub(crate) fn join_days(&self, today: i64) -> Option<Joining> {
        #[derive(Default)]
        struct Unit {
            slices: Vec<(i64, Arc<Slice>)>,
            rows: u64,
            bytes: u64,
            sparse: bool,
        }
        if !self.schema.extras.monthly {
            return None;
        }
        let months = self.parts.range(..today).collect::<Vec<_>>();
        let month = |day: i64| crate::compact::Period::Month.of(day.saturating_mul(DAY));
        for days in months.chunk_by(|a, b| month(*a.0) == month(*b.0)) {
            let mut units = BTreeMap::<(i64, &str), Unit>::new();
            let mut names = HashMap::<&str, i64>::new();
            for &(&day, part) in days {
                let single = part.cold.len() == 1 && part.index.is_empty();
                for s in part.cold.values() {
                    let file = &s.meta.files[0];
                    let name = file.segment.hash.as_str();
                    if !file.joined() && !single {
                        continue;
                    }
                    let first = *names.entry(name).or_insert(day);
                    let unit = units.entry((first, name)).or_default();
                    unit.slices.push((day, s.clone()));
                    unit.rows += s.meta.rows;
                    unit.bytes += s.meta.files.iter().map(cold::File::bytes).sum::<u64>();
                    unit.sparse = file.joined() && unit.rows * 4 < file.segment.rows as u64 * 3;
                }
            }
            let mut group = Unit::default();
            let mut count = 0;
            let open = |u: &Unit| u.sparse || u.bytes < MONTH_BYTES / 4 * 3;
            for unit in units.into_values().filter(open) {
                if count > 0
                    && (group.bytes + unit.bytes > MONTH_BYTES
                        || group.rows + unit.rows > MONTH_ROWS)
                {
                    if count > 1 || group.sparse {
                        break;
                    }
                    (group, count) = (Unit::default(), 0);
                }
                group.slices.extend(unit.slices);
                group.rows += unit.rows;
                group.bytes += unit.bytes;
                group.sparse |= unit.sparse;
                count += 1;
            }
            if count > 1 || group.sparse {
                group.slices.sort_by_key(|(day, s)| (*day, s.meta.start));
                let mut table = Self::new((*self.schema).clone());
                table.schema = self.schema.clone();
                table.widths = self.widths.clone();
                return Some(Joining {
                    table,
                    slices: group.slices,
                });
            }
        }
        None
    }
    /// Use the shared file for every day that still has the same slice. False
    /// if none has.
    pub(crate) fn place_days(&mut self, done: &Joined) -> bool {
        if self.schema.id != done.id {
            return false;
        }
        let mut placed = false;
        for (day, old, new) in &done.slices {
            let start = old.meta.start;
            let same = self.parts.get(day).and_then(|p| p.cold.get(&start));
            if !same.is_some_and(|s| Arc::ptr_eq(s, old)) {
                continue;
            }
            let p = Arc::make_mut(self.parts.get_mut(day).expect("checked day"));
            match new {
                Some(new) => p.cold.insert(start, new.clone()),
                None => p.cold.remove(&start),
            };
            placed = true;
        }
        placed
    }
    /// Pin everything needed to write a range as one slice at the log index of
    /// this table. A range has whole minutes and contains any slice it touches.
    pub(crate) fn rewrite(&self, day: i64, range: (i64, i64), height: u64) -> Option<Rewrite> {
        let part = self.parts.get(&day)?;
        let mut table = Self::new((*self.schema).clone());
        table.schema = self.schema.clone();
        table.widths = self.widths.clone();
        table.parts.insert(day, part.clone());
        Some(Rewrite {
            table,
            day,
            range,
            height,
        })
    }
    /// Replace a range by its slice, unless it no longer has the same slices.
    /// Rows that were written in the meantime stay in the index.
    pub(crate) fn swap(&mut self, done: &Rewritten) -> bool {
        let (start, end) = done.range;
        let Some(part) = self.parts.get(&done.day) else {
            return false;
        };
        if self.schema.id != done.id
            || !part
                .slices(start, end)
                .map(Arc::as_ptr)
                .eq(done.inputs.iter().map(Arc::as_ptr))
            // Points that were deleted in the meantime would come back.
            || self
                .purges
                .end(done.slice.meta.height + 1)
                .is_some_and(|t| t > start)
        {
            return false;
        }
        let p = Arc::make_mut(self.parts.get_mut(&done.day).expect("checked day"));
        for s in &done.inputs {
            p.cold.remove(&s.meta.start);
        }
        p.cold.insert(start, done.slice.clone());
        let height = done.slice.meta.height;
        let minutes = start.div_euclid(MINUTE)..=end.div_euclid(MINUTE);
        let mut gone = vec![];
        for (&minute, keys) in p.minutes.range(minutes) {
            let old = keys
                .iter()
                .filter(|k| p.index[*k].version <= height)
                .cloned()
                .collect::<Vec<_>>();
            gone.push((minute, old.len() == keys.len(), old));
        }
        p.forget(gone);
        true
    }
    /// Delete all points before a time and return their number. Whole days go
    /// at once, only files of the last day have to be read.
    pub(crate) fn purge(&mut self, before: i64, index: u64) -> Result<u64> {
        let last = before.div_euclid(DAY);
        let mut uploads = self.runs.values().flat_map(|r| r.uploads());
        if let Some(upload) = uploads.find(|m| m.starts_before(before)) {
            return Err(upload.uncut());
        }
        if self.purges.0.iter().filter(|p| p.0 > before).count() >= Purges::MOST {
            return Err(Error::limit("too many deletions with an earlier end"));
        }
        let mut rows = 0;
        if let Some(p) = self.parts.get(&last) {
            rows = p
                .count_before(&self.schema, before)
                .map_err(Error::storage)?;
        }
        if let Some(p) = self.parts.get_mut(&last) {
            let p = Arc::make_mut(p);
            p.cut(before, index);
            p.live -= rows;
        }
        let days = self
            .parts
            .range(..last)
            .map(|(d, _)| *d)
            .collect::<Vec<_>>();
        for day in days {
            rows += self.parts.remove(&day).map_or(0, |p| p.live);
        }
        let runs = self.runs.range(..before).map(|(t, _)| *t);
        let runs = runs.collect::<Vec<_>>();
        if !runs.is_empty() {
            self.directory = Default::default();
        }
        for start in runs {
            let Some(run) = self.runs.remove(&start) else {
                continue;
            };
            rows += run.rows() as u64;
            if let Some(rest) = run.after(before) {
                rows -= rest.rows() as u64;
                self.runs.insert(rest.meta.start, Arc::new(rest));
            }
        }
        self.rows -= rows;
        self.purges.add(before, index);
        self.last_write = index;
        Ok(rows)
    }
    /// The log index of the last deletion that covers a point, or 0.
    pub(crate) fn purged(&self, k: &Key) -> u64 {
        if self.purges.0.is_empty() {
            return 0;
        }
        unsigned_time(&k.bytes).map_or(0, |t| self.purges.height(t))
    }
    /// Move the oldest indexed rows of a day that was just loaded into slices.
    pub(crate) fn shed(
        &mut self,
        dir: &Path,
        day: i64,
        height: u64,
        need: usize,
        target: usize,
    ) -> Result<()> {
        let before = self.parts[&day].blocks.clone();
        for (range, _) in self.hot_ranges(day, i64::MAX, need, target) {
            let job = self
                .rewrite(day, range, height)
                .ok_or_else(|| Error::internal("missing day"))?;
            let done = job.run(dir, &|_| Ok(()))?;
            if !self.swap(&done) {
                return Err(Error::internal("conflicting time slice"));
            }
        }
        let p = Arc::make_mut(self.parts.get_mut(&day).expect("loaded day"));
        let left = p.blocks.clone();
        p.superseded.extend(
            before
                .into_iter()
                .filter(|b| !left.iter().any(|l| Arc::ptr_eq(l, b))),
        );
        Ok(())
    }
    /// Persist pending rows and merge small files. The choice of files is local
    /// to this node. Keys, versions and tombstones stay the same, so replicas
    /// may merge at different times without diverging. Only an ordinary table
    /// forgets keys that were deleted at or before the horizon.
    pub(crate) fn checkpoint(
        &self,
        dir: &Path,
        compact: bool,
        budget: &MergeBudget,
        horizon: u64,
    ) -> Result<Self> {
        self.checkpoint_within(dir, compact, budget, &LIMITS, horizon)
    }
    fn checkpoint_within(
        &self,
        dir: &Path,
        compact: bool,
        budget: &MergeBudget,
        limits: &Limits,
        horizon: u64,
    ) -> Result<Self> {
        let mut out = self.clone();
        let old = |e: &Entry| !self.schema.series && e.deleted() && e.version <= horizon;
        let cols = self.columns();
        let now = SystemTime::now();
        let today = crate::value::now().div_euclid(DAY);
        for (&day, part) in &self.parts {
            // A large immutable partition naturally spans many files. Merge
            // when deltas accumulate, never merely because it is large.
            let finished = !compact
                && self.schema.series
                && day < today
                && part.settled(now, limits)
                && budget.take(part.index.len());
            if !part.superseded.is_empty() {
                let mut part = (**part).clone();
                part.superseded.clear();
                out.parts.insert(day, Arc::new(part));
            }
            // Many deleted keys cost as much memory as rows. Without this rule
            // an emptied queue would keep them until its next merge.
            let dead = part.index.len().saturating_sub(part.live as usize);
            let bury = !self.schema.series
                && dead > DEAD_KEYS.max(part.live as usize / 2)
                && part.index.values().filter(|e| old(e)).count() > dead / 2;
            if part.dirty.is_empty() && !compact && !finished && !bury {
                continue;
            }
            let merge =
                !part.blocks.is_empty() && (compact || finished || bury || part.crowded(limits));
            if part.dirty.is_empty() && !merge {
                continue;
            }
            let keys = if merge {
                // All files are replaced, so no older version of a dropped key
                // can come back.
                part.index
                    .iter()
                    .filter(|(_, e)| !old(e))
                    .map(|(k, _)| k)
                    .collect::<Vec<_>>()
            } else {
                part.dirty.iter().collect()
            };
            let mut updated = (**part).clone();
            if merge {
                updated.blocks.clear();
                for (k, _) in part.index.iter().filter(|(_, e)| old(e)) {
                    updated.index.remove(k);
                    updated.bytes -= weight(k);
                }
            }
            let mut keys = keys.as_slice();
            while !keys.is_empty() {
                let (file, entries) =
                    self.write_file(dir, part, keys, &cols, limits, &|_| Ok(()))?;
                let (stored, rest) = keys.split_at(entries.len());
                for (offset, (&key, e)) in stored.iter().zip(entries).enumerate() {
                    if !matches!(e.location, Location::Deleted) {
                        updated.index.insert(
                            key.clone(),
                            Entry {
                                version: e.version,
                                location: Location::Disk(file.clone(), offset),
                            },
                        );
                    }
                }
                updated.blocks.push(file);
                keys = rest;
            }
            updated.dirty.clear();
            updated.superseded.clear();
            out.parts.insert(day, Arc::new(updated));
        }
        Ok(out)
    }
    /// Partitions with their checkpoint files, the oldest first.
    pub(crate) fn fragments(&self) -> impl Iterator<Item = Fragment> {
        self.parts.iter().map(|(&day, p)| Fragment {
            day,
            hashes: p.blocks.iter().map(|b| b.meta.hash.clone()).collect(),
            bytes: p.blocks.iter().map(|b| b.meta.size).sum(),
            cold: p.cold_files().map(|b| b.meta.hash.clone()).collect(),
            slices: p.cold.len(),
            cold_bytes: p
                .cold
                .values()
                .flat_map(|s| &s.meta.files)
                .map(cold::File::bytes)
                .sum(),
            rows: p.index.len() as u64 + p.cold.values().map(|s| s.meta.rows).sum::<u64>(),
            least: p.least(&LIMITS),
        })
    }
    /// Pin a partition that still begins with these files. Later checkpoints can
    /// have added more, which are merged too.
    pub(crate) fn merging(&self, day: i64, hashes: &[String], horizon: u64) -> Option<Merging> {
        let part = self.parts.get(&day)?;
        let found = part.blocks.iter().map(|b| &b.meta.hash);
        if part.blocks.len() < 2 || !found.take(hashes.len()).eq(hashes) || part.least(&LIMITS) > 1
        {
            return None;
        }
        let mut table = Self::new((*self.schema).clone());
        table.schema = self.schema.clone();
        table.widths = self.widths.clone();
        table.purges = self.purges.clone();
        table.parts.insert(day, part.clone());
        Some(Merging {
            table,
            day,
            horizon,
        })
    }
    /// Write a day that still has these slices as one. Includes its indexed rows,
    /// so that its checkpoint files are not needed any more either.
    pub(crate) fn rewrite_day(&self, day: i64, files: &[String], height: u64) -> Option<Rewrite> {
        let part = self.parts.get(&day)?;
        if !part.cold_files().map(|b| &b.meta.hash).eq(files) {
            return None;
        }
        self.rewrite(day, part.range()?, height)
    }
    /// Replace the files of a partition by the merged one. Rows that changed in
    /// the meantime keep their new values, and files of later checkpoints stay.
    /// False if the old files or the slices beside them are not the same.
    pub(crate) fn place_files(&mut self, done: &MergedFiles) -> bool {
        fn same<T>(old: &[Weak<T>], new: impl Iterator<Item = *const T>) -> bool {
            old.iter().map(Weak::as_ptr).eq(new)
        }
        let Some(part) = self.parts.get(&done.day) else {
            return false;
        };
        let count = done.inputs.len();
        if self.schema.id != done.id
            || self.purges != done.purges
            || !same(
                &done.inputs,
                part.blocks.iter().take(count).map(Arc::as_ptr),
            )
            || !same(&done.cold, part.cold.values().map(Arc::as_ptr))
        {
            return false;
        }
        let p = Arc::make_mut(self.parts.get_mut(&done.day).expect("checked day"));
        for (offset, (key, version)) in done.keys.iter().enumerate() {
            if let Some(e) = p.index.get_mut(key)
                && e.version == *version
                && matches!(e.location, Location::Disk(..))
            {
                e.location = Location::Disk(done.file.clone(), offset);
            }
        }
        for (key, version) in &done.forgotten {
            if p.index
                .get(key)
                .is_some_and(|e| e.version == *version && e.deleted())
            {
                p.index.remove(key);
                p.bytes -= weight(key);
            }
        }
        p.blocks.splice(..count, [done.file.clone()]);
        true
    }
    /// Write as many of these keys as fit into one file, in their order. Return
    /// the file and the entries of the keys in it. Only a bounded batch of rows
    /// is in memory at a time.
    fn write_file<'a>(
        &self,
        dir: &Path,
        part: &'a Partition,
        keys: &[&SharedKey],
        cols: &[usize],
        limits: &Limits,
        written: &dyn Fn(usize) -> Result<()>,
    ) -> Result<(Arc<Block>, Vec<&'a Entry>)> {
        let mut writer = SegmentWriter::new(
            dir,
            &self.schema,
            &Options {
                rows: limits.group_rows,
                ..Options::default()
            },
        )?;
        let mut entries = Vec::new();
        let batch = self.batch_size(cols).min(limits.group_rows);
        for keys in keys[..keys.len().min(limits.file_rows)].chunks(batch) {
            if writer.size() >= limits.file_bytes {
                break;
            }
            let window = keys.iter().map(|&k| &part.index[k]).collect::<Vec<_>>();
            for source in window.iter().filter_map(|e| e.file()) {
                source.confirm()?;
            }
            let rows = materialize(&self.schema, window.iter().copied(), cols)?;
            let items = keys
                .iter()
                .zip(&window)
                .zip(&rows)
                .map(|((&key, e), row)| DiskRow {
                    key,
                    version: e.version,
                    row: (!matches!(e.location, Location::Deleted)).then_some(row.as_slice()),
                })
                .collect::<Vec<_>>();
            writer.append(&self.schema, &items)?;
            entries.extend(window);
            written(entries.len())?;
        }
        let file = writer.finish(dir, &self.schema, vec![])?;
        // Keep the footer, it has the time range of the file.
        file.reader(&self.schema)?;
        Ok((file, entries))
    }
    /// Install a checkpoint without blocking subsequent log application. Preserve
    /// the newer schema, dirty keys and tombstones from the live generation.
    pub fn adopt(&mut self, older: &Table, height: u64) {
        if older.schema.id != self.schema.id {
            return;
        }
        self.adopt_runs(older);
        for (&day, persisted) in &older.parts {
            if let Some(current) = self.parts.get(&day) {
                if Arc::ptr_eq(current, persisted) {
                    continue;
                }
                let mut persisted = persisted.clone();
                // Deletions since then also apply to the stored state.
                for &(before, index) in self.purges.0.iter().filter(|p| p.1 > height) {
                    if before > day * DAY {
                        Arc::make_mut(&mut persisted).cut(before, index);
                    }
                }
                let mut next = persisted.clone();
                // Rows that the checkpoint moved to a slice stay there. Then
                // the other maps have to follow the reduced index.
                let same = current.cold.len() == persisted.cold.len()
                    && current
                        .cold
                        .values()
                        .zip(persisted.cold.values())
                        .all(|(a, b)| Arc::ptr_eq(a, b));
                for k in &current.dirty {
                    let e = &current.index[k];
                    if e.version > height {
                        let p = Arc::make_mut(&mut next);
                        let ts = self.schema.series.then(|| unsigned_time(k)).flatten();
                        p.invalidate_proof(ts);
                        if p.index.insert(k.clone(), e.clone()).is_none() {
                            p.bytes += weight(k);
                            if !same && let Some(ts) = ts {
                                p.record_time(k, ts);
                            }
                        }
                        p.dirty.insert(k.clone());
                    }
                }
                let p = Arc::make_mut(&mut next);
                p.live = current.live;
                if self.schema.series && same {
                    p.minutes = current.minutes.clone();
                    p.first_indexed = current.first_indexed;
                    p.series = current.series.clone();
                }
                self.parts.insert(day, next);
            }
        }
    }
}

/// A pinned day of one table to write a range of it as a slice.
pub(crate) struct Rewrite {
    table: Table,
    day: i64,
    range: (i64, i64),
    height: u64,
}
/// A finished slice that is not part of its table yet.
pub(crate) struct Rewritten {
    id: String,
    day: i64,
    range: (i64, i64),
    inputs: Vec<Arc<Slice>>,
    pub slice: Arc<Slice>,
}
impl Rewrite {
    /// Rows to read, including replaced ones.
    pub fn rows(&self) -> u64 {
        let part = &self.table.parts[&self.day];
        let cold = part.slices(self.range.0, self.range.1);
        part.index.len() as u64 + cold.map(|s| s.meta.rows).sum::<u64>()
    }
    /// Files that are not needed once the new slice has taken a whole day.
    pub fn paths(&self) -> Vec<PathBuf> {
        let part = &self.table.parts[&self.day];
        part.own_files().map(|b| b.path.clone()).collect()
    }
    /// Calls `step` with the number of rows so far. An error ends the work.
    pub fn run(&self, dir: &Path, step: &dyn Fn(u64) -> Result<()>) -> Result<Rewritten> {
        let part = &self.table.parts[&self.day];
        let (start, end) = self.range;
        let inputs = part.slices(start, end).cloned().collect::<Vec<_>>();
        if inputs
            .iter()
            .any(|s| s.meta.start < start || s.meta.end > end)
        {
            return Err(Error::internal("time slice across a range"));
        }
        for block in inputs.iter().flat_map(|s| &s.blocks) {
            block.confirm()?;
        }
        let minutes = start.div_euclid(MINUTE)..=end.div_euclid(MINUTE);
        let mut keys = part
            .minutes
            .range(minutes)
            .flat_map(|(_, m)| m.iter())
            .collect::<Vec<_>>();
        keys.sort_unstable();
        let hot = keys.into_iter().map(|k| (k, &part.index[k]));
        let mut out = Builder::new(dir, &self.table.schema, self.range, self.height);
        for source in hot.clone().filter_map(|(_, e)| e.file()) {
            source.confirm()?;
        }
        let mut done = 0;
        self.table.merged(part, self.range, hot, &mut |rows| {
            done += rows.len() as u64;
            step(done)?;
            let items = rows
                .iter()
                .map(|r| DiskRow {
                    key: &r.key,
                    version: r.version,
                    row: (!r.deleted).then_some(r.row.as_slice()),
                })
                .collect::<Vec<_>>();
            out.append(&items)
        })?;
        let slice = out
            .finish()?
            .ok_or_else(|| Error::internal("empty time slice"))?;
        Ok(Rewritten {
            id: self.table.schema.id.clone(),
            day: self.day,
            range: self.range,
            inputs,
            slice: Arc::new(slice),
        })
    }
}

/// Pinned days of a month that become one file.
pub(crate) struct Joining {
    /// Without any rows.
    table: Table,
    slices: Vec<(i64, Arc<Slice>)>,
}
/// Days with their new place, none for a day without any row left.
pub(crate) struct Joined {
    id: String,
    slices: Vec<(i64, Arc<Slice>, Option<Arc<Slice>>)>,
}
impl Joining {
    pub fn range(&self) -> (i64, i64) {
        let all = || self.slices.iter().map(|(_, s)| &s.meta);
        let start = all().map(|m| m.start).min().unwrap_or(0);
        (start, all().map(|m| m.end).max().unwrap_or(0))
    }
    pub fn run(&self, dir: &Path, step: &dyn Fn(u64) -> Result<()>) -> Result<Joined> {
        let t = &self.table;
        let old = self.slices.iter().map(|(_, s)| s.clone());
        let batch = t.batch_size(&t.columns());
        let new = cold::join(dir, &t.schema, &old.collect::<Vec<_>>(), batch, step)?;
        let slices = self.slices.iter().zip(new);
        Ok(Joined {
            id: t.schema.id.clone(),
            slices: slices.map(|((d, s), n)| (*d, s.clone(), n)).collect(),
        })
    }
}
impl Joined {
    pub fn blocks(&self) -> &[Arc<Block>] {
        let first = self.slices.iter().find_map(|(_, _, new)| new.as_ref());
        first.map_or(&[], |s| &s.blocks)
    }
    pub fn rows(&self) -> u64 {
        let new = self.slices.iter().filter_map(|(_, _, new)| new.as_ref());
        new.map(|s| s.meta.rows).sum()
    }
}

#[cfg(test)]
mod checkpoint_tests;
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{engine::State, ingest};

    /// Rows of one tag must not cost a pass over all others, whatever part of
    /// the day is read. Only a window with few rows per series is read by time.
    #[test]
    fn a_tag_filter_seeks_its_series() {
        let mut state = State::initial("lab");
        let mut points = String::new();
        for minute in 0..240 {
            for tag in 0..20 {
                points += &format!("m,site=a,tag=t{tag} value={minute} {}\n", minute * 60);
            }
        }
        let cmd = ingest::prepare(&state, "lab", &points, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let t = state.database("lab").unwrap().table("m").unwrap();
        let part = &t.parts[&0];
        assert!(part.few_series(None));
        assert!(part.few_series(Some(60..=159)));
        assert!(part.few_series(Some(60..=64)));
        assert!(!part.few_series(Some(60..=63)));

        let time = t.schema.time().unwrap();
        let tag = t.schema.idx("tag").unwrap();
        for (first, last) in [(60, 60), (60, 63), (60, 64), (60, 159), (0, 239)] {
            let mut filter = Filter {
                start: first * MINUTE,
                end: last * MINUTE,
                ..Filter::default()
            };
            filter.tags.insert(tag, "t7".into());
            let mut rows = t.scan(&filter, &[time, tag]).unwrap();
            rows.sort_by_key(|r| match r[0] {
                Value::Time(ts) => ts,
                _ => panic!("no time"),
            });
            let want = (first..=last)
                .map(|m| vec![Value::Time(m * MINUTE), Value::Text("t7".into())])
                .collect::<Vec<_>>();
            assert_eq!(rows, want, "{first} to {last}");
        }
    }
}
