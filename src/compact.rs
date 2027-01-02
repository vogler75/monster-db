//! Fewer files for one table on this node, on request of an administrator.
//!
//! A plan only names files. The work runs beside reads and writes on a pinned
//! state, one group of files at a time. The next checkpoint puts the result in
//! place if the files are still there. Neither queries nor writes wait for it,
//! and values written in the meantime take precedence as always.
use crate::{
    bulk::merge::{self, MergedRun},
    engine::State,
    error::{Error, Result},
    replication::{cluster::Replica, machine::Store},
    schema::DAY,
    storage::Block,
    table::{MergedFiles, Merging, Rewrite, Rewritten, Table},
};
use chrono::Datelike;
use std::{
    collections::{BTreeMap, HashMap},
    ops::RangeInclusive,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::time::sleep;

/// Most work of one job. The rest needs another one.
const MAX_BYTES: u64 = 8 << 30;
const MAX_GROUPS: usize = 256;
/// Written files that may wait for a checkpoint.
const STAGED_BYTES: u64 = 256 << 20;
/// Space to leave for the log and regular checkpoints.
const RESERVE: u64 = 256 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Write consecutive uploads as one file.
    Bulk,
    /// Write the checkpoint files of a partition as one file.
    Checkpoints,
    /// Write the slices and checkpoint files of a day as one slice.
    Slices,
}
impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Bulk => "MERGE_BULK",
            Self::Checkpoints => "MERGE_CHECKPOINTS",
            Self::Slices => "MERGE_SLICES",
        }
    }
    pub fn parse(name: &str) -> Result<Self> {
        [Self::Bulk, Self::Checkpoints, Self::Slices]
            .into_iter()
            .find(|m| m.name() == name)
            .ok_or_else(|| Error::invalid("unknown compaction mode"))
    }
}

/// The uploads of a file begin in the same UTC period.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Period {
    Day,
    Month,
    Year,
}
impl Period {
    pub fn parse(name: &str) -> Result<Self> {
        match name {
            "DAY" => Ok(Self::Day),
            "MONTH" => Ok(Self::Month),
            "YEAR" => Ok(Self::Year),
            _ => Err(Error::invalid("unknown compaction period")),
        }
    }
    /// The same number for all times of one period.
    pub fn of(self, time: i64) -> i64 {
        let date = chrono::DateTime::from_timestamp_nanos(time);
        match self {
            Self::Day => time.div_euclid(DAY),
            Self::Month => i64::from(date.year()) * 12 + i64::from(date.month0()),
            Self::Year => date.year().into(),
        }
    }
}
/// How many uploads become one file.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Target {
    /// Stored size of the uploads in one file.
    pub bytes: u64,
    pub period: Option<Period>,
}
impl Target {
    pub const MIN: u64 = 16 << 20;
    pub const MAX: u64 = 512 << 20;
}
impl Default for Target {
    fn default() -> Self {
        Self {
            bytes: 128 << 20,
            period: None,
        }
    }
}

/// Files that become one. Names them without keeping them alive.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Group {
    source: Source,
    pub files: usize,
    /// Expected number of new files. Only a large day needs more than one.
    pub after: usize,
    pub bytes: u64,
}
#[derive(Clone, Debug, PartialEq)]
enum Source {
    /// Start and hash of each file with uploads.
    Runs(Vec<(i64, String)>),
    /// Partition and the hashes of its files.
    Files(i64, Vec<String>),
    /// Day and the hashes of the files of its slices.
    Slices(i64, Vec<String>),
}
impl Group {
    /// Space for the new file. Merged rows can compress less well.
    pub fn space(&self) -> u64 {
        self.bytes + self.bytes / 2
    }
}
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Plan {
    pub groups: Vec<Group>,
    /// Files that stay as they are, by reason.
    pub skipped: BTreeMap<&'static str, usize>,
    /// Groups and files beyond the limits of one job.
    pub left: (usize, usize),
}
impl Plan {
    pub fn files(&self) -> usize {
        self.groups.iter().map(|g| g.files).sum()
    }
    pub fn after(&self) -> usize {
        self.groups.iter().map(|g| g.after).sum()
    }
    pub fn bytes(&self) -> u64 {
        self.groups.iter().map(|g| g.bytes).sum()
    }
    pub fn space(&self) -> u64 {
        self.groups.iter().map(Group::space).sum()
    }
    fn skip(&mut self, reason: &'static str, files: usize) {
        if files > 0 {
            *self.skipped.entry(reason).or_default() += files;
        }
    }
    fn close(&mut self, open: &mut Open) {
        let open = std::mem::take(open);
        match open.files.len() {
            0 => {}
            1 if open.uploads > 1 => self.skip("MERGED", 1),
            1 => self.skip("SINGLE", 1),
            files => self.add(Group {
                source: Source::Runs(open.files),
                files,
                after: 1,
                bytes: open.bytes,
            }),
        }
    }
    fn add(&mut self, group: Group) {
        let full = self.groups.len() >= MAX_GROUPS || self.bytes() + group.bytes > MAX_BYTES;
        if full || self.left.0 > 0 {
            self.left.0 += 1;
            self.left.1 += group.files;
        } else {
            self.groups.push(group);
        }
    }
}

/// Neighbouring files that are to become one.
#[derive(Default)]
struct Open {
    files: Vec<(i64, String)>,
    uploads: usize,
    period: Option<i64>,
    /// Size of the uploads, and of the files that they are in now.
    size: u64,
    bytes: u64,
}

/// Select files from metadata only, the oldest first.
pub(crate) fn plan(
    state: &State,
    table: &Table,
    mode: Mode,
    target: Target,
    within: Option<&RangeInclusive<i64>>,
    today: i64,
) -> Result<Plan> {
    if within.is_some() && !table.schema.series {
        return Err(Error::invalid("only a time series has files by period"));
    }
    let mut uses = HashMap::<&str, usize>::new();
    for file in state.files() {
        *uses.entry(&file.meta.hash).or_default() += 1;
    }
    let shared = |hash: &str| uses.get(hash).is_some_and(|n| *n > 1);
    let inside = |day: i64| within.is_none_or(|days| days.contains(&day));
    let mut plan = Plan::default();
    match mode {
        Mode::Bulk => {
            // The original sizes decide, so that a file which compresses better
            // than its uploads is not written again and again.
            let mut open = Open::default();
            for run in table.runs.values() {
                let segment = &run.meta.segment;
                let days = [run.meta.start, run.meta.end].map(|t| inside(t.div_euclid(DAY)));
                let reason = if days != [true; 2] {
                    days.contains(&true).then_some("CROSSES_PERIOD")
                } else if shared(&segment.hash) {
                    Some("SHARED")
                } else {
                    let uploads = run.uploads();
                    let size = uploads.iter().map(|m| m.segment.size).sum::<u64>();
                    let period = target.period.map(|p| p.of(run.meta.start));
                    if open.uploads + uploads.len() > merge::MAX_UPLOADS
                        || open.size + size > target.bytes
                        || open.period != period
                    {
                        plan.close(&mut open);
                    }
                    open.files.push((run.meta.start, segment.hash.clone()));
                    open.period = period;
                    open.uploads += uploads.len();
                    open.size += size;
                    open.bytes += segment.size;
                    continue;
                };
                // A file only has neighbours.
                plan.close(&mut open);
                if let Some(reason) = reason {
                    plan.skip(reason, 1);
                }
            }
            plan.close(&mut open);
        }
        Mode::Checkpoints => {
            for part in table.fragments() {
                if table.schema.series && !inside(part.day) {
                    continue;
                }
                plan.skip("SLICE", part.cold.len());
                let files = part.hashes.len();
                let reason = if files < 2 {
                    Some("SINGLE")
                } else if table.schema.series && part.day >= today {
                    Some("CURRENT_DAY")
                } else if let Some(reason) = oversize(files, part.least) {
                    Some(reason)
                } else if part.hashes.iter().any(|h| shared(h)) {
                    Some("SHARED")
                } else {
                    None
                };
                match reason {
                    Some(reason) => plan.skip(reason, files),
                    None => plan.add(Group {
                        source: Source::Files(part.day, part.hashes),
                        files,
                        after: 1,
                        bytes: part.bytes,
                    }),
                }
            }
        }
        Mode::Slices => {
            for part in table.fragments() {
                if part.slices == 0 || !inside(part.day) {
                    continue;
                }
                let bytes = part.cold_bytes + part.bytes;
                let files = part.cold.len() + part.hashes.len();
                let after = crate::cold::files(part.rows, bytes);
                let mut hashes = part.cold.iter().chain(&part.hashes);
                let reason = if part.day >= today {
                    Some("CURRENT_DAY")
                } else if part.slices == 1 && part.hashes.is_empty() {
                    Some("SINGLE")
                } else if files <= after {
                    Some("MERGED")
                } else if hashes.any(|h| shared(h)) {
                    Some("SHARED")
                } else {
                    None
                };
                match reason {
                    Some(reason) => plan.skip(reason, files),
                    None => plan.add(Group {
                        source: Source::Slices(part.day, part.cold),
                        files,
                        after,
                        bytes,
                    }),
                }
            }
        }
    }
    Ok(plan)
}

/// Why files that need at least `least` files cannot become a single one.
fn oversize(files: usize, least: usize) -> Option<&'static str> {
    match least {
        0 | 1 => None,
        _ if files <= least => Some("MERGED"),
        _ => Some("TOO_LARGE"),
    }
}

enum Pinned {
    Runs(merge::Merging),
    Files(Merging),
    Slice(Rewrite),
}
enum Output {
    Runs(MergedRun),
    Files(MergedFiles),
    Slice(Rewritten),
}
/// A new file for the next checkpoint.
pub(crate) struct Done {
    database: String,
    table: String,
    installed: u64,
    output: Output,
    /// 0 while it waits, then 1 if it was published or 2 if not.
    settled: AtomicU8,
}
impl Done {
    fn files(&self) -> Vec<&Block> {
        match &self.output {
            Output::Runs(r) => vec![r.file()],
            Output::Files(f) => vec![&f.file],
            Output::Slice(s) => s.slice.blocks.iter().map(|b| &**b).collect(),
        }
    }
    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        self.files().into_iter().map(|b| b.path.as_path())
    }
    fn size(&self) -> u64 {
        self.files().iter().map(|b| b.meta.size).sum()
    }
    /// A snapshot of another node can have replaced the pinned state.
    pub fn valid(&self, store: &Store) -> bool {
        self.installed == store.installed.load(Ordering::Acquire)
    }
    pub fn settle(&self, published: bool) {
        let result = if published { 1 } else { 2 };
        self.settled.store(result, Ordering::Release);
    }
}
impl State {
    /// Put a new file in place. False if the files that it replaces changed.
    pub(crate) fn compact(&mut self, done: &Done) -> bool {
        self.databases
            .get_mut(&done.database)
            .and_then(|d| d.tables.get_mut(&done.table))
            .is_some_and(|t| match &done.output {
                Output::Runs(r) => t.place_runs(r),
                Output::Files(f) => t.place_files(f),
                Output::Slice(s) => t.swap(s),
            })
    }
}

/// Observed and stopped by clients while the work runs.
#[derive(Default)]
pub(crate) struct Progress {
    /// Input bytes of finished groups and of the current one.
    pub bytes: AtomicU64,
    /// Groups whose work has ended in any way.
    pub groups: AtomicU64,
    pub publishing: AtomicBool,
    pub cancelled: AtomicBool,
    pub result: parking_lot::Mutex<Published>,
}
#[derive(Clone, Default)]
pub(crate) struct Published {
    pub groups: u64,
    pub files_before: u64,
    pub files_after: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// Groups that stayed as they are because their files had changed.
    pub changed: u64,
    /// Groups that would not have become a single file.
    pub oversized: u64,
    /// Replaced files that can still have readers.
    pub replaced: Vec<PathBuf>,
}

/// What a job works on.
pub(crate) struct Order {
    pub database: String,
    pub table: String,
    pub id: String,
    pub installed: u64,
    pub groups: Vec<Group>,
}
fn cancelled() -> Error {
    Error::new("57014", "compaction cancelled")
}
/// Pin the files of a group. Nothing if they are not all there any more.
fn pin(state: &State, order: &Order, group: &Group) -> Option<(Pinned, Vec<PathBuf>)> {
    let table = state.table(&order.database, &order.table).ok()?;
    if table.schema.id != order.id {
        return None;
    }
    match &group.source {
        Source::Runs(runs) => {
            let job = table.merging_runs(runs)?;
            let paths = job.paths();
            Some((Pinned::Runs(job), paths))
        }
        Source::Files(day, hashes) => {
            let job = table.merging(*day, hashes, state.horizon())?;
            let paths = job.paths();
            Some((Pinned::Files(job), paths))
        }
        Source::Slices(day, hashes) => {
            let job = table.rewrite_day(*day, hashes, state.index)?;
            let paths = job.paths();
            Some((Pinned::Slice(job), paths))
        }
    }
}
struct Staged {
    done: Arc<Done>,
    files: u64,
    bytes: u64,
    paths: Vec<PathBuf>,
}
fn write(
    store: &Store,
    order: &Order,
    group: &Group,
    progress: &Progress,
) -> Result<Option<Staged>> {
    let pinned = pin(&store.state.load_full(), order, group);
    if order.installed != store.installed.load(Ordering::Acquire) {
        return Err(Error::new(
            "40001",
            "another node has replaced the data of this one, preview again",
        ));
    }
    let Some((job, paths)) = pinned else {
        progress.result.lock().changed += 1;
        return Ok(None);
    };
    let dir = store.disk.tables();
    if let Some(free) = crate::management::metrics::free_bytes(&dir)
        && free < group.space() + RESERVE
    {
        return Err(Error::new(
            "53100",
            format!(
                "{} MiB of free disk space are not enough for the next file and {} MiB in reserve",
                free >> 20,
                RESERVE >> 20
            ),
        ));
    }
    let before = progress.bytes.load(Ordering::Acquire);
    let step = |done: u64, total: u64| {
        #[cfg(feature = "test-controls")]
        crate::faults::slow_compact();
        let share = u128::from(group.bytes) * u128::from(done) / u128::from(total.max(1));
        let share = (share as u64).min(group.bytes);
        progress.bytes.fetch_max(before + share, Ordering::AcqRel);
        if progress.cancelled.load(Ordering::Acquire) || store.slices.is_closed() {
            return Err(cancelled());
        }
        Ok(())
    };
    let files = paths.len() as u64;
    let output = match job {
        Pinned::Runs(job) => Output::Runs(job.run(&dir, &step)?),
        Pinned::Slice(job) => {
            let rows = job.rows();
            Output::Slice(job.run(&dir, &|done| step(done, rows))?)
        }
        Pinned::Files(job) => match job.run(&dir, &step)? {
            Ok(merged) => Output::Files(merged),
            Err(partial) => {
                let mut result = progress.result.lock();
                match partial {
                    Some(path) => {
                        store.discard(&path);
                        result.oversized += 1;
                    }
                    None => result.changed += 1,
                }
                return Ok(None);
            }
        },
    };
    let done = Arc::new(Done {
        database: order.database.clone(),
        table: order.table.clone(),
        installed: order.installed,
        output,
        settled: AtomicU8::new(0),
    });
    #[cfg(feature = "test-controls")]
    crate::faults::crash(crate::faults::COMPACTED);
    store.compacted.lock().push(done.clone());
    Ok(Some(Staged {
        done,
        files,
        bytes: group.bytes,
        paths,
    }))
}
/// Request checkpoints until each of these files is in place or refused.
async fn publish(node: &Replica, staged: &mut Vec<Staged>, progress: &Progress) -> Result<()> {
    let mut asked: Option<Instant> = None;
    progress.publishing.store(true, Ordering::Release);
    loop {
        staged.retain(|s| {
            let settled = s.done.settled.load(Ordering::Acquire);
            let mut result = progress.result.lock();
            match settled {
                0 => return true,
                1 => {
                    result.groups += 1;
                    result.files_before += s.files;
                    result.files_after += s.done.files().len() as u64;
                    result.bytes_before += s.bytes;
                    result.bytes_after += s.done.size();
                    result.replaced.extend(s.paths.iter().cloned());
                }
                _ => result.changed += 1,
            }
            false
        });
        if staged.is_empty() {
            progress.publishing.store(false, Ordering::Release);
            return Ok(());
        }
        if node.store.disk.fault.get().is_some() || node.store.slices.is_closed() {
            return Err(Error::unavailable("this node stops"));
        }
        if asked.is_none_or(|t| t.elapsed() >= Duration::from_secs(1)) {
            let request = node.raft.trigger().snapshot().await;
            request.map_err(Error::internal)?;
            asked = Some(Instant::now());
        }
        sleep(Duration::from_millis(20)).await;
    }
}
/// Work through all groups. Those that are finished remain valid if a later one
/// fails or the job is cancelled.
pub(crate) async fn run(node: Replica, order: Order, progress: Arc<Progress>) -> Result<()> {
    let store = node.store.clone();
    let _task = store.work.compaction.start();
    // The background merge would only repeat the work on the same slices.
    struct Manual<'a>(&'a AtomicBool);
    impl Drop for Manual<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let slices = |g: &Group| matches!(g.source, Source::Slices(..));
    let manual = order.groups.iter().any(slices);
    store.slices.manual.store(manual, Ordering::Release);
    let _manual = Manual(&store.slices.manual);
    let order = Arc::new(order);
    let mut staged = vec![];
    let mut outcome = Ok(());
    let mut total = 0;
    for i in 0..order.groups.len() {
        // The memory limit of the key index matters more.
        while store.slices.moves() && !progress.cancelled.load(Ordering::Acquire) {
            sleep(Duration::from_millis(100)).await;
        }
        if progress.cancelled.load(Ordering::Acquire) {
            outcome = Err(cancelled());
            break;
        }
        let task = {
            let (store, order, progress) = (store.clone(), order.clone(), progress.clone());
            tokio::task::spawn_blocking(move || write(&store, &order, &order.groups[i], &progress))
        };
        match task.await.unwrap_or_else(|e| Err(Error::internal(e))) {
            Ok(Some(new)) => {
                // A clean-up that had already begun could have removed a file
                // of the same name from an earlier attempt.
                let guard = store.serial.lock().await;
                let waiting = new.done.settled.load(Ordering::Acquire) == 0;
                if waiting && !new.done.paths().all(Path::is_file) {
                    store
                        .compacted
                        .lock()
                        .retain(|d| !Arc::ptr_eq(d, &new.done));
                    new.done.settle(false);
                }
                drop(guard);
                staged.push(new);
            }
            Ok(None) => {}
            Err(e) => {
                outcome = Err(e);
                break;
            }
        }
        total += order.groups[i].bytes;
        progress.bytes.store(total, Ordering::Release);
        progress.groups.fetch_add(1, Ordering::AcqRel);
        if staged.iter().map(|s| s.done.size()).sum::<u64>() >= STAGED_BYTES {
            publish(&node, &mut staged, &progress).await?;
        }
    }
    publish(&node, &mut staged, &progress).await?;
    outcome
}

/// Remove replaced files after their last reader, also without new checkpoints.
pub async fn reclaim(node: Replica) -> std::io::Result<()> {
    loop {
        sleep(Duration::from_secs(2)).await;
        let store = node.store.clone();
        let guard = store.serial.lock().await;
        let job = store.clone();
        tokio::task::spawn_blocking(move || job.reclaim_idle()).await?;
        drop(guard);
    }
}

#[cfg(test)]
mod tests;
