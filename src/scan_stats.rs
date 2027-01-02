//! Local, opt-in scan accounting for the storage acceptance tests.
//! No names, row data or query text are returned by the production build.
use crate::{engine::State, replication::log::Disk, storage::Block};
use parking_lot::Mutex;
use parquet::file::reader::{ChunkReader, Length};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::Read,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};

static RECORD: AtomicBool = AtomicBool::new(false);
static SERIES_ONLY: AtomicBool = AtomicBool::new(false);
static FORCE: AtomicBool = AtomicBool::new(false);
static BYTES: AtomicU64 = AtomicU64::new(0);
static WRITTEN: AtomicU64 = AtomicU64::new(0);
static WRITTEN_TOTAL: AtomicU64 = AtomicU64::new(0);
static PUBLISHED: AtomicU64 = AtomicU64::new(0);
static LOG_SYNCS: AtomicU64 = AtomicU64::new(0);
static LOG_SYNC_NS: AtomicU64 = AtomicU64::new(0);
static POSITION_SYNCS: AtomicU64 = AtomicU64::new(0);
static POSITION_SYNC_NS: AtomicU64 = AtomicU64::new(0);

// Count successful immediate redb commits. Position-only transactions are
// a subset. Timing includes redb's commit work as well as the disk flush.
pub fn log_sync(elapsed: Duration) {
    LOG_SYNCS.fetch_add(1, Ordering::Relaxed);
    LOG_SYNC_NS.fetch_add(elapsed.as_nanos() as u64, Ordering::Relaxed);
}
pub fn position_sync(elapsed: Duration) {
    POSITION_SYNCS.fetch_add(1, Ordering::Relaxed);
    POSITION_SYNC_NS.fetch_add(elapsed.as_nanos() as u64, Ordering::Relaxed);
}

static STATS: Mutex<Stats> = Mutex::new(Stats {
    scanned: 0,
    returned: 0,
    keys: 0,
    reads: 0,
    groups: BTreeSet::new(),
    files: BTreeSet::new(),
    columns: BTreeSet::new(),
});
#[derive(Default)]
struct Stats {
    scanned: u64,
    returned: u64,
    keys: u64,
    reads: u64,
    groups: BTreeSet<(String, usize)>,
    files: BTreeSet<String>,
    columns: BTreeSet<String>,
}
pub fn start(full: bool, series_only: bool) {
    RECORD.store(false, Ordering::Release);
    *STATS.lock() = Stats::default();
    BYTES.store(0, Ordering::Relaxed);
    WRITTEN.store(0, Ordering::Relaxed);
    SERIES_ONLY.store(series_only, Ordering::Relaxed);
    FORCE.store(full, Ordering::Release);
    RECORD.store(true, Ordering::Release);
}
pub fn forced() -> bool {
    FORCE.load(Ordering::Acquire)
}
pub fn finish() -> Value {
    RECORD.store(false, Ordering::Release);
    let full = FORCE.swap(false, Ordering::AcqRel);
    let s = std::mem::take(&mut *STATS.lock());
    json!({"forced":full,"rowsDecoded":s.scanned,"rowsDelivered":s.returned,"keysExamined":s.keys,"reads":s.reads,
        "files":s.files.len(),"groups":s.groups.len(),"columns":s.columns,
        "parquetBytesRead":BYTES.load(Ordering::Relaxed),"parquetBytesWritten":WRITTEN.load(Ordering::Relaxed)})
}
pub fn usage(disk: &Disk) -> std::io::Result<Value> {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
    let mut system = System::new();
    let pid = sysinfo::get_current_pid().map_err(std::io::Error::other)?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing()
            .with_memory()
            .with_cpu()
            .with_disk_usage(),
    );
    let p = system
        .process(pid)
        .ok_or_else(|| std::io::Error::other("process unavailable"))?;
    Ok(
        json!({"rssBytes":p.memory(),"cpuMs":p.accumulated_cpu_time(),
        "ioWriteBytes":p.disk_usage().total_written_bytes,"ioReadBytes":p.disk_usage().total_read_bytes,
        "logBytesAppended":disk.log_bytes_appended.load(Ordering::Relaxed),
        "logSyncs":LOG_SYNCS.load(Ordering::Relaxed),
        "logSyncNs":LOG_SYNC_NS.load(Ordering::Relaxed),
        "positionSyncs":POSITION_SYNCS.load(Ordering::Relaxed),
        "positionSyncNs":POSITION_SYNC_NS.load(Ordering::Relaxed),
        "parquetBytesWritten":WRITTEN_TOTAL.load(Ordering::Relaxed),
        "parquetFilesPublished":PUBLISHED.load(Ordering::Relaxed),
        "parquetSyncs":PUBLISHED.load(Ordering::Relaxed) * SYNCS_PER_FILE}),
    )
}
pub fn footprint(state: &State, disk: &Disk) -> std::io::Result<Value> {
    let (slices, sliced_rows) = state.slice_totals();
    let (log, meta, consensus) = disk.sizes()?;
    let mut groups = 0;
    let mut files = 0;
    let mut bytes = 0;
    let mut live = 0;
    let mut keys = 0;
    for db in state.databases.values() {
        for table in db.tables.values() {
            live += table.rows;
            keys += table.index_bytes();
            for f in table.files() {
                groups += f.group_count();
                files += 1;
                bytes += f.meta.size;
            }
        }
    }
    Ok(
        json!({"sliceCount":slices,"slicedRows":sliced_rows,"indexBytes":state.index_size(),
        "index":state.index,"liveRows":live,"parquetBytes":bytes,"indexPayloadBytes":keys,"fileCount":files,"groupCount":groups,
        "retryRows":state.receipts.count(),"retryParquetBytes":state.receipts.files().map(|b|b.meta.size).sum::<u64>(),
        "logPayloadBytes":log,"metadataPayloadBytes":meta,"redbFileBytes":consensus}),
    )
}
// A managed graph always reads some topology metadata. The graph benchmark
// compares only the time-series I/O with equivalent direct SQL.
pub fn recording(series: bool) -> bool {
    RECORD.load(Ordering::Relaxed) && (series || !SERIES_ONLY.load(Ordering::Relaxed))
}
pub fn tally(series: bool, keys: usize, rows: usize) {
    if recording(series) {
        let mut s = STATS.lock();
        s.keys += keys as u64;
        s.returned += rows as u64;
    }
}
/// A new file is synchronized before and after its rename, and its directory
/// where the system supports that.
const SYNCS_PER_FILE: u64 = if cfg!(unix) { 3 } else { 2 };
pub fn published() {
    PUBLISHED.fetch_add(1, Ordering::Relaxed);
}
pub fn written(bytes: u64) {
    WRITTEN_TOTAL.fetch_add(bytes, Ordering::Relaxed);
    if RECORD.load(Ordering::Relaxed) {
        WRITTEN.fetch_add(bytes, Ordering::Relaxed);
    }
}
pub fn project(
    block: &Block,
    offsets: &[usize],
    columns: impl Iterator<Item = String>,
    groups: impl Iterator<Item = usize>,
) {
    if !RECORD.load(Ordering::Relaxed) {
        return;
    }
    let mut s = STATS.lock();
    s.scanned += offsets.len() as u64;
    s.reads += 1;
    s.files.insert(block.meta.hash.clone());
    s.columns.extend(columns);
    let mut start = 0;
    let mut pos = 0;
    for (group, count) in groups.enumerate() {
        let end = start + count;
        if offsets.get(pos).is_some_and(|&o| o < end) {
            s.groups.insert((block.meta.hash.clone(), group));
            pos += offsets[pos..].partition_point(|&o| o < end);
        }
        start = end;
    }
}
/// Native bulk imports decode entire projected row groups and filter the
/// resulting Arrow batches. Count files even when their footers prune every
/// group, and count the rows actually decoded before the row filter.
pub fn bulk_project(block: &Block, columns: impl Iterator<Item = String>, groups: &[usize]) {
    if !recording(true) {
        return;
    }
    let mut s = STATS.lock();
    s.reads += 1;
    s.files.insert(block.meta.hash.clone());
    s.columns.extend(columns);
    s.groups
        .extend(groups.iter().map(|&g| (block.meta.hash.clone(), g)));
}
pub fn external(id: &str, columns: impl Iterator<Item = String>, groups: &[usize]) {
    if recording(false) {
        let mut s = STATS.lock();
        s.reads += 1;
        s.files.insert(id.to_owned());
        s.columns.extend(columns);
        s.groups.extend(groups.iter().map(|&g| (id.to_owned(), g)));
    }
}
pub fn bulk_decoded(rows: usize) {
    if recording(true) {
        STATS.lock().scanned += rows as u64;
    }
}

// Count bytes consumed at the Parquet ChunkReader boundary. This does not
// estimate physical disk traffic when the OS page cache is warm.
pub struct Source<F = crate::pack::Piece>(pub F, pub bool);
pub struct Meter<R>(R, bool);
fn count(n: usize, series: bool) {
    if recording(series) {
        BYTES.fetch_add(n as u64, Ordering::Relaxed);
    }
}
impl<R: Read> Read for Meter<R> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read(b)?;
        count(n, self.1);
        Ok(n)
    }
}
impl<F: Length> Length for Source<F> {
    fn len(&self) -> u64 {
        self.0.len()
    }
}
impl<F: ChunkReader> ChunkReader for Source<F> {
    type T = Meter<F::T>;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        self.0.get_read(start).map(|r| Meter(r, self.1))
    }
    fn get_bytes(&self, start: u64, n: usize) -> parquet::errors::Result<bytes::Bytes> {
        let b = self.0.get_bytes(start, n)?;
        count(b.len(), self.1);
        Ok(b)
    }
}
