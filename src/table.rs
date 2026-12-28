//! Persistent primary / series indexes. Every read view pins exactly the
//! immutable files and pending row versions that were live at its log index.
use crate::{
    error::{Error, Result},
    schema::{DAY, Key, Role, Schema, unsigned_time},
    storage::{Block, DiskRow, Options, Segment},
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

const SEGMENT_ROWS: usize = 32768;
const MINUTE: i64 = 60_000_000_000;
/// Files of a past day must be this old before the day counts as finished.
/// Late data and backfills would otherwise rewrite it again and again.
const SETTLE: Duration = Duration::from_secs(3600);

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
type SharedKey = Arc<[u8]>;
use imbl::{OrdMap, OrdSet};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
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
    // One encoded tag tuple per occupied day and series. The same key
    // encoding is used in the ordered row index, ending in an eight-byte
    // sortable time. Late arrivals only add a prefix if it is new.
    series: OrdSet<SharedKey>,
    blocks: Vec<Arc<Block>>,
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
        self.minutes
            .entry(ts.div_euclid(MINUTE))
            .or_default()
            .insert(key.clone());
        let prefix = &key[..key.len() - 8];
        if !self.series.contains(prefix) {
            self.series.insert(SharedKey::from(prefix));
        }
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
    fn ideal_blocks(&self) -> usize {
        self.index.len().div_ceil(SEGMENT_ROWS)
    }
    /// Whether an unchanged day has avoidable files and none is recent.
    /// Large days tolerate a few extra files before a complete rewrite.
    fn settled(&self, now: SystemTime) -> bool {
        let ideal = self.ideal_blocks();
        self.dirty.is_empty()
            && self.blocks.len() > ideal + ideal / 4
            && self.blocks.iter().all(|b| {
                b.modified()
                    .and_then(|time| now.duration_since(time).ok())
                    .is_some_and(|age| age >= SETTLE)
            })
    }
}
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
}
pub(crate) type Measurements = OrdMap<String, Arc<BTreeSet<u16>>>;
#[derive(Clone, Debug, Serialize, Deserialize)]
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
}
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
    fn matches_series(&self, prefix: &[u8]) -> bool {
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
    fn series_range(&self, s: &Schema) -> Option<(Vec<u8>, Vec<u8>)> {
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
        for (h, slot) in hours
            .iter()
            .enumerate()
            .take(if self.schema.series { 24 } else { 1 })
        {
            if slot.get().is_none() {
                let digest = if self.schema.series {
                    // Minute index includes tombstones. Minute, then key is a
                    // stable order independent of physical segment boundaries.
                    let start = day * 1440 + h as i64 * 60;
                    let keys = p
                        .minutes
                        .range(start..start + 60)
                        .flat_map(|(_, m)| m.iter());
                    self.hash_range(keys.map(|k| (k, &p.index[k])))?
                } else {
                    self.hash_range(p.index.iter())?
                };
                let _ = slot.set(digest);
            }
            hash.update(slot.get().unwrap());
        }
        Ok(())
    }
    fn hash_range<'a>(
        &self,
        mut iter: impl Iterator<Item = (&'a SharedKey, &'a Entry)>,
    ) -> Result<[u8; 32]> {
        use sha2::Digest;
        let mut hash = sha2::Sha256::new();
        let cols = self.columns();
        loop {
            let chunk = iter
                .by_ref()
                .take(self.batch_size(&cols))
                .collect::<Vec<_>>();
            if chunk.is_empty() {
                break;
            }
            let rows = materialize(&self.schema, chunk.iter().map(|(_, e)| *e), &cols)?;
            for ((key, e), row) in chunk.into_iter().zip(rows) {
                hash.update(
                    rmp_serde::to_vec(&(key, matches!(e.location, Location::Deleted), row))
                        .map_err(Error::internal)?,
                );
            }
        }
        Ok(hash.finalize().into())
    }

    /// Digest the given UTC hours in one pass over the key index. Segments are
    /// ordered by key, so one pass per hour would decode every page 24 times.
    fn hash_hours(&self, p: &Partition, wanted: [bool; 24], scan: &Scan) -> Result<HourDigests> {
        use sha2::Digest;
        let slot = |key: &SharedKey| {
            if self.schema.series {
                hour(unsigned_time(key).unwrap_or(0))
            } else {
                0
            }
        };
        let mut hashes = std::array::from_fn::<_, 24, _>(|_| sha2::Sha256::new());
        let cols = self.columns();
        let batch = self.batch_size(&cols);
        let mut iter = p.index.iter().filter(|(key, _)| wanted[slot(key)]);
        loop {
            let chunk = iter.by_ref().take(batch).collect::<Vec<_>>();
            if chunk.is_empty() {
                break;
            }
            let rows = materialize(&self.schema, chunk.iter().map(|(_, e)| *e), &cols)?;
            let count = chunk.len();
            for ((key, e), row) in chunk.into_iter().zip(rows) {
                hashes[slot(key)].update(
                    rmp_serde::to_vec(&(
                        key,
                        e.version,
                        matches!(e.location, Location::Deleted),
                        row,
                    ))
                    .map_err(Error::internal)?,
                );
            }
            scan.step(count)?;
        }
        Ok(hashes.map(|h| h.finalize().into()))
    }

    pub fn hash_into(&self, hash: &mut sha2::Sha256, scan: &Scan) -> Result<()> {
        use sha2::Digest;
        hash.update(rmp_serde::to_vec(&(&self.schema, self.last_write)).map_err(Error::internal)?);
        for r in self.runs.values() {
            hash.update(rmp_serde::to_vec(&r.meta).map_err(Error::internal)?);
        }
        for (&part, p) in &self.parts {
            let digests = if scan.reuse {
                let hours = p.replicated.get_or_init(Box::default);
                let wanted = std::array::from_fn(|h| hours[h].get().is_none());
                if wanted.contains(&true) {
                    let fresh = self.hash_hours(p, wanted, scan)?;
                    for (slot, digest) in hours.iter().zip(fresh) {
                        // Concurrent comparisons of one snapshot agree.
                        let _ = slot.set(digest);
                    }
                }
                std::array::from_fn(|h| *hours[h].get().unwrap())
            } else {
                self.hash_hours(p, [true; 24], scan)?
            };
            hash.update(rmp_serde::to_vec(&(part, digests)).map_err(Error::internal)?);
        }
        Ok(())
    }
    pub fn new(schema: Schema) -> Self {
        Self {
            widths: Arc::new(vec![0; schema.columns.len()]),
            schema: Arc::new(schema),
            parts: OrdMap::new(),
            runs: OrdMap::new(),
            directory: Default::default(),
            rows: 0,
            last_write: 0,
            measurements: Default::default(),
        }
    }
    pub fn partitions(&self) -> usize {
        self.parts.len() + self.runs.len()
    }
    pub fn files(&self) -> impl Iterator<Item = &Arc<Block>> {
        self.parts
            .values()
            .flat_map(|p| &p.blocks)
            .chain(self.runs.values().map(|r| &r.block))
    }
    pub(crate) fn segments(&self) -> impl Iterator<Item = SegmentInfo> {
        let blocks = self.parts.values().flat_map(|p| &p.blocks).map(|block| {
            SegmentInfo::native(&block.meta, "checkpoint", block.time_bounds(&self.schema))
        });
        blocks.chain(self.runs.values().map(|run| {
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
        self.parts.range(days).map(|(&day, part)| {
            let live = part
                .index
                .values()
                .filter(|e| !matches!(e.location, Location::Deleted));
            (day, live.count() as u64)
        })
    }
    /// A time with at least `need` live regular rows between it and the newest
    /// or oldest end of the range, from the minute index alone.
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
            let mut minutes = part.minutes.iter();
            while let Some((&minute, keys)) = if asc {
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
                let live = keys
                    .iter()
                    .filter(|k| !matches!(part.index[*k].location, Location::Deleted))
                    .count();
                if live >= need {
                    return Some(if asc { last } else { first });
                }
                need -= live;
            }
        }
        None
    }
    /// The same for the rows that pass the tag predicates, from the key index
    /// alone. Days without such a series cost one test per series.
    pub(crate) fn tagged_bound(
        &self,
        f: &Filter,
        mut need: usize,
        asc: bool,
        cancel: impl Fn() -> bool,
    ) -> Option<i64> {
        use std::ops::Bound::Included;
        if f.start > f.end {
            return None;
        }
        let mut parts = self
            .parts
            .range(f.start.div_euclid(DAY)..=f.end.div_euclid(DAY));
        while let Some((_, part)) = if asc { parts.next() } else { parts.next_back() } {
            if cancel() {
                return None;
            }
            let mut times = vec![];
            for prefix in part.series.iter().filter(|p| f.matches_series(p)) {
                let key = |t| {
                    let mut bytes = prefix.to_vec();
                    bytes.extend(crate::schema::signed(t));
                    bytes
                };
                let (first, last) = (key(f.start), key(f.end));
                let mut keys = part
                    .index
                    .range::<_, [u8]>((Included(first.as_slice()), Included(last.as_slice())));
                // No series contributes more than `need` rows to the result.
                let mut left = need;
                while left > 0
                    && let Some((key, entry)) = if asc { keys.next() } else { keys.next_back() }
                {
                    if !matches!(entry.location, Location::Deleted) {
                        times.extend(unsigned_time(key));
                        left -= 1;
                    }
                }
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
    pub fn version(&self, k: &Key) -> u64 {
        self.entry(k).map_or(0, |e| e.version)
    }
    pub fn exists(&self, k: &Key) -> bool {
        self.entry(k)
            .is_some_and(|e| !matches!(e.location, Location::Deleted))
    }
    pub fn get(&self, k: &Key) -> Result<Option<Row>> {
        let Some(e) = self.entry(k) else {
            return Ok(None);
        };
        if matches!(e.location, Location::Deleted) {
            return Ok(None);
        }
        Ok(materialize(&self.schema, std::iter::once(e), &self.columns())?.pop())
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
            let entries = batch
                .iter()
                .map(|k| {
                    self.entry(k)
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
    pub fn put(&mut self, k: &Key, row: Option<Arc<Row>>, version: u64) {
        self.put_inner(k, row, version, None)
    }
    pub(crate) fn put_observation(
        &mut self,
        k: &Key,
        row: Arc<Row>,
        version: u64,
        fields: &[usize],
    ) {
        self.put_inner(k, Some(row), version, Some(fields))
    }
    fn put_inner(
        &mut self,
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
                if let Some(s) = v.text()
                    && s.len() > self.widths[i]
                {
                    Arc::make_mut(&mut self.widths)[i] = s.len();
                }
            }
        }
        if let Some(row) = &row {
            self.learn_row(row);
        }
        let p = Arc::make_mut(self.parts.entry(k.partition).or_default());
        let existing = p.index.get_key_value(k.bytes.as_slice());
        let present = existing.is_some_and(|(_, e)| !matches!(e.location, Location::Deleted));
        let key = existing
            .map(|(key, _)| key.clone())
            .unwrap_or_else(|| SharedKey::from(k.bytes.as_slice()));
        let new_key = existing.is_none();
        let patch = if let (Some(fields), Some(row), Some((_, prior))) = (fields, &row, existing) {
            let base = match &prior.location {
                Location::Disk(file, offset)
                    if row.iter().enumerate().any(|(i, v)| {
                        !fields.contains(&i) && v.text().is_some_and(|s| s.len() >= 1024)
                    }) =>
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
        if new_key && let Some(ts) = time {
            p.record_time(&key, ts);
        }
        self.rows = self.rows + u64::from(row.is_some()) - u64::from(present);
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
            let e = self.entry(key).filter(|e| {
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
                            .flat_map(|prefix| {
                                use std::ops::Bound::Included;
                                let bound = |t| {
                                    let mut bytes = prefix.to_vec();
                                    bytes.extend(crate::schema::signed(t));
                                    bytes
                                };
                                part.index.range::<_, [u8]>((
                                    Included(bound(filter.start).as_slice()),
                                    Included(bound(filter.end).as_slice()),
                                ))
                            }),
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
            runs: self.runs.values().map(|r| r.meta.clone()).collect(),
            schema: self.schema.clone(),
            widths: self.widths.clone(),
            last_write: self.last_write,
            measurements: self.measurements.clone(),
            parts: self
                .parts
                .iter()
                .map(|(k, p)| (*k, p.blocks.iter().map(|b| b.meta.clone()).collect()))
                .collect(),
        }
    }
    pub fn load(
        image: &TableImage,
        height: u64,
        verify: &(dyn Fn(&Segment) -> Result<PathBuf> + Sync),
    ) -> Result<Self> {
        use rayon::prelude::*;
        let mut s = (*image.schema).clone();
        s.validate()?;
        let mut table = Self::new(s);
        table.last_write = image.last_write;
        table.measurements = image.measurements.clone();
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
        // Partitions are independent. Within one, later segments supersede
        // earlier ones, so index its segments in order.
        let load_part = |part: i64, segments: &[Segment]| -> Result<(Partition, u64)> {
            let mut p = Partition::default();
            for meta in segments {
                let b = Block::verified_block(verify(meta)?, meta.clone())?;
                b.index(&table.schema, |key, version, deleted, offset| {
                    if version == 0
                        || version > height
                        || p.index
                            .get(key.as_slice())
                            .is_some_and(|v| v.version >= version)
                    {
                        return Err(Error::internal("out of order or invalid key revision"));
                    }
                    if table.schema.series
                        && unsigned_time(&key).is_none_or(|v| v.div_euclid(DAY) != part)
                    {
                        return Err(Error::internal("bad time partition"));
                    }
                    let location = if deleted {
                        Location::Deleted
                    } else {
                        Location::Disk(b.clone(), offset)
                    };
                    let key = SharedKey::from(key);
                    if table.schema.series
                        && let Some(ts) = unsigned_time(&key)
                    {
                        p.record_time(&key, ts);
                    }
                    p.index.insert(key, Entry { version, location });
                    Ok(())
                })?;
                p.blocks.push(b);
            }
            let rows = p
                .index
                .values()
                .filter(|v| !matches!(v.location, Location::Deleted))
                .count() as u64;
            Ok((p, rows))
        };
        let parts = image
            .parts
            .iter()
            .collect::<Vec<_>>()
            .into_par_iter()
            .map(|(&part, segments)| Ok((part, load_part(part, segments)?)))
            .collect::<Result<Vec<_>>>()?;
        for (part, (p, rows)) in parts {
            table.rows += rows;
            table.parts.insert(part, Arc::new(p));
        }
        let blocks = image
            .runs
            .par_iter()
            .map(|r| {
                if r.version == 0 || r.version > image.last_write || r.version > height {
                    return Err(Error::internal("bad segment version"));
                }
                Block::verified_block(verify(&r.segment)?, r.segment.clone())
            })
            .collect::<Result<Vec<_>>>()?;
        for (r, block) in image.runs.iter().zip(blocks) {
            table.attach(r.clone(), block)?;
        }
        table.last_write = image.last_write;
        Ok(table)
    }
    pub(crate) fn occupied(&self, start: i64, end: i64) -> bool {
        self.parts
            .range(start.div_euclid(DAY)..=end.div_euclid(DAY))
            .any(|(_, p)| {
                p.index
                    .keys()
                    .any(|k| unsigned_time(k).is_some_and(|t| (start..=end).contains(&t)))
            })
    }
    /// Persist pending rows and merge small files. The choice of files is local
    /// to this node. Keys, versions and tombstones stay the same, so replicas
    /// may merge at different times without diverging.
    pub(crate) fn checkpoint(
        &self,
        dir: &Path,
        compact: bool,
        budget: &MergeBudget,
    ) -> Result<Self> {
        let mut out = self.clone();
        let cols = self.columns();
        let now = SystemTime::now();
        let today = crate::value::now().div_euclid(DAY);
        for (&day, part) in &self.parts {
            // A large immutable partition naturally spans many segments. Merge
            // when deltas accumulate, never merely because it is large.
            let finished = !compact
                && self.schema.series
                && day < today
                && part.settled(now)
                && budget.take(part.index.len());
            if part.dirty.is_empty() && !compact && !finished {
                continue;
            }
            let physical: usize = part.blocks.iter().map(|b| b.meta.rows).sum();
            let ideal = part.ideal_blocks();
            let crowded = part.blocks.len() >= 6
                && (part.blocks.len() > ideal.saturating_mul(2).max(5)
                    || physical.saturating_sub(part.index.len()) > part.index.len() / 3);
            let merge = !part.blocks.is_empty() && (compact || finished || crowded);
            if part.dirty.is_empty() && !merge {
                continue;
            }
            let keys = if merge {
                part.index.keys().collect::<Vec<_>>()
            } else {
                part.dirty.iter().collect()
            };
            let mut updated = (**part).clone();
            if merge {
                updated.blocks.clear()
            }
            for chunk in keys.chunks(SEGMENT_ROWS) {
                let entries = chunk.iter().map(|&k| &part.index[k]).collect::<Vec<_>>();
                for source in entries.iter().filter_map(|e| e.file()) {
                    source.confirm()?;
                }
                let file = Block::write_streamed(
                    dir,
                    &self.schema,
                    entries.len(),
                    &Options::default(),
                    |append| {
                        let batch = self.batch_size(&cols);
                        for (keys, window) in chunk.chunks(batch).zip(entries.chunks(batch)) {
                            let rows = materialize(&self.schema, window.iter().copied(), &cols)?;
                            let items = keys
                                .iter()
                                .zip(window)
                                .zip(&rows)
                                .map(|((&key, e), row)| DiskRow {
                                    key,
                                    version: e.version,
                                    row: (!matches!(e.location, Location::Deleted))
                                        .then_some(row.as_slice()),
                                })
                                .collect::<Vec<_>>();
                            append(&items)?;
                        }
                        Ok(())
                    },
                )?;
                for (offset, (&key, e)) in chunk.iter().zip(&entries).enumerate() {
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
            }
            updated.dirty.clear();
            out.parts.insert(day, Arc::new(updated));
        }
        Ok(out)
    }
    /// Install a checkpoint without blocking subsequent log application. Preserve
    /// the newer schema, dirty keys and tombstones from the live generation.
    pub fn adopt(&mut self, older: &Table, height: u64) {
        if older.schema.id != self.schema.id {
            return;
        }
        for (&day, persisted) in &older.parts {
            if let Some(current) = self.parts.get(&day) {
                if Arc::ptr_eq(current, persisted) {
                    continue;
                }
                let mut next = persisted.clone();
                for k in &current.dirty {
                    let e = &current.index[k];
                    if e.version > height {
                        let p = Arc::make_mut(&mut next);
                        p.invalidate_proof(self.schema.series.then(|| unsigned_time(k)).flatten());
                        p.index.insert(k.clone(), e.clone());
                        p.dirty.insert(k.clone());
                    }
                }
                if self.schema.series {
                    Arc::make_mut(&mut next).minutes = current.minutes.clone();
                    Arc::make_mut(&mut next).series = current.series.clone();
                }
                self.parts.insert(day, next);
            }
        }
    }
}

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
