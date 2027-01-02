//! Keeps the key index of live series within the memory limit of this node.
//!
//! The oldest indexed rows move to time slices before the index reaches its
//! limit, and small slices are combined in the background. Both write new files
//! from a pinned state. The next checkpoint puts them in place, so that the
//! manifest and the index always change together. Only moving rows requests a
//! checkpoint at once. Each one also writes the new rows of every table, which
//! would leave many tiny files after each merge.
use crate::{
    engine::State,
    error::{Error, Result},
    replication::{cluster::Replica, machine::Store},
    schema::DAY,
    storage::Block,
    table::{Joined, Joining, MINUTE, Rewrite, Rewritten, Table},
};
use parking_lot::Mutex;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};
use tokio::time::sleep;

/// Thresholds derived from the configured limit.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limit(pub usize);
impl Limit {
    /// Start moving rows out of the index here,
    pub fn high(self) -> usize {
        self.0 / 4 * 3
    }
    /// also those of the current minute here,
    pub fn urgent(self) -> usize {
        self.0 / 8 * 7
    }
    /// until it is this small again.
    pub fn low(self) -> usize {
        self.0 / 2
    }
    /// Index memory that one new slice replaces.
    pub fn slice(self) -> usize {
        (self.0 / 8).max(1)
    }
    /// Memory for summaries and footers of slices.
    pub fn cache(self) -> usize {
        (self.0 / 8).clamp(16 << 20, 256 << 20)
    }
}

/// Size of combined slices that may wait for a checkpoint. The slices that they
/// replace need about the same space until then.
const WAITING_BYTES: u64 = 1 << 30;
/// Each of them is compared with every further one.
const WAITING: usize = 256;

/// Rows of a minute can arrive this much later without a second slice.
const LATE: i64 = 5_000_000_000;

type Place = (String, (i64, i64));
pub(crate) struct Job {
    database: String,
    table: String,
    place: Place,
    merge: bool,
    work: Work,
    /// Rows written so far.
    rows: Arc<AtomicU64>,
}
/// A merge that is running, for its table in the dashboard.
pub(crate) struct Running {
    pub table: String,
    pub period: String,
    pub started: i64,
    pub files: usize,
    pub total: u64,
    pub rows: Arc<AtomicU64>,
}
/// The last merge of a table whose file is in use.
#[derive(Clone)]
pub(crate) struct Merged {
    pub period: String,
    pub finished: i64,
    pub files: (usize, usize),
    pub rows: u64,
}
enum Work {
    Range(Rewrite),
    /// Finished days of a month share one file.
    Days(Joining),
}
pub(crate) enum Output {
    Range(Rewritten),
    Days(Joined),
}
impl Output {
    pub fn blocks(&self) -> &[Arc<Block>] {
        match self {
            Self::Range(r) => &r.slice.blocks,
            Self::Days(d) => d.blocks(),
        }
    }
    fn rows(&self) -> u64 {
        match self {
            Self::Range(r) => r.slice.meta.rows,
            Self::Days(d) => d.rows(),
        }
    }
}
pub(crate) struct Finished {
    database: String,
    table: String,
    place: Place,
    merge: bool,
    period: String,
    files: usize,
    installed: u64,
    pub done: Output,
}

#[derive(Default)]
pub(crate) struct Slices {
    /// Written slices for the next checkpoint.
    pub finished: Mutex<Vec<Arc<Finished>>>,
    merging: Mutex<Option<Place>>,
    pub(crate) running: Mutex<Option<Running>>,
    /// By the ID of the table, until a restart.
    pub(crate) merged: Mutex<HashMap<String, Merged>>,
    moving: Mutex<Vec<Place>>,
    stop_merge: AtomicBool,
    /// An administrator merges slices, possibly the same ones.
    pub(crate) manual: AtomicBool,
    closed: AtomicBool,
}
impl Slices {
    /// Let running background work end soon.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.stop_merge.store(true, Ordering::Release);
    }
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    /// Rows are moving out of the key index because it is almost full.
    pub(crate) fn moves(&self) -> bool {
        !self.moving.lock().is_empty()
    }
    /// Combined slices that no checkpoint has taken yet. Read them before the
    /// state, which has them in place once they are gone from here.
    fn waiting(&self) -> Vec<Arc<Finished>> {
        let finished = self.finished.lock();
        finished.iter().filter(|f| f.merge).cloned().collect()
    }
}
impl Slices {
    /// A checkpoint uses these files from now on, except for rejected ones.
    pub(crate) fn publish(&self, taken: &[Arc<Finished>]) {
        let mut finished = self.finished.lock();
        for f in finished.iter().filter(|f| f.merge) {
            if taken.iter().any(|t| Arc::ptr_eq(f, t)) {
                let merged = Merged {
                    period: f.period.clone(),
                    finished: crate::value::now(),
                    files: (f.files, f.done.blocks().len()),
                    rows: f.done.rows(),
                };
                self.merged.lock().insert(f.place.0.clone(), merged);
            }
        }
        finished.retain(|f| !taken.iter().any(|t| Arc::ptr_eq(f, t)));
    }
    /// Files of a table that wait for a checkpoint, the finished days that can
    /// become a slice now, and the next such day with its time.
    pub(crate) fn outlook(&self, table: &Table) -> (usize, usize, Option<(i64, i64)>) {
        let waiting = self.waiting();
        let id = &table.schema.id;
        let mut busy = places(&waiting).collect::<Vec<_>>();
        busy.retain(|p| p.0 == *id);
        let own = waiting.iter().filter(|f| f.place.0 == *id);
        let written = own.map(|f| f.done.blocks().len()).sum();
        busy.extend(self.merging.lock().clone());
        let now = crate::value::now();
        let free = |day: i64| {
            let start = day.saturating_mul(DAY);
            let place = (id.clone(), (start, start.saturating_add(DAY - 1)));
            !busy.iter().any(|b| overlaps(b, &place))
        };
        let days = table.merge_times(now).filter(|(day, _)| free(*day));
        let (due, later) = days.partition::<Vec<_>, _>(|(_, at)| *at <= now);
        let next = later.into_iter().min_by_key(|(_, at)| *at);
        (written, due.len(), next)
    }
}
/// Whether to request a checkpoint for combined slices now. On a quiet node it
/// writes no other files, and no regular checkpoint would follow.
fn due(waiting: &[Arc<Finished>], quiet: bool, limit: u64) -> bool {
    let files = waiting.iter().flat_map(|f| f.done.blocks());
    let many = waiting.len() >= WAITING;
    !waiting.is_empty() && (quiet || many || files.map(|b| b.meta.size).sum::<u64>() >= limit)
}
fn places(finished: &[Arc<Finished>]) -> impl Iterator<Item = Place> {
    finished.iter().map(|f| f.place.clone())
}

fn overlaps(a: &Place, b: &Place) -> bool {
    a.0 == b.0 && a.1.0 <= b.1.1 && b.1.0 <= a.1.1
}
impl State {
    /// Estimated memory of the key index of all time series.
    pub fn index_size(&self) -> usize {
        let tables = self.databases.values().flat_map(|d| d.tables.values());
        tables.map(|t| t.index_size()).sum()
    }
    /// Estimated memory of the keys and indexes of all ordinary tables.
    pub fn table_memory(&self) -> usize {
        let tables = self.databases.values().flat_map(|d| d.tables.values());
        tables.map(|t| t.key_memory()).sum()
    }
    /// Refuse new rows of ordinary tables beyond a memory limit.
    pub(crate) fn admit_rows(&self, command: &crate::engine::Command, limit: usize) -> Result<()> {
        if limit == usize::MAX || self.table_memory() < limit {
            return Ok(());
        }
        for c in &command.changes {
            let crate::engine::Change::Write { table, rows, .. } = c else {
                continue;
            };
            let Ok(t) = self.table(&command.db, table) else {
                continue;
            };
            if t.schema.series {
                continue;
            }
            for m in rows.iter().filter(|m| m.row.is_some()) {
                if !t.exists(&m.key)? {
                    return Err(Error::new(
                        "53200",
                        "the keys of ordinary tables use all of table_memory_bytes",
                    ));
                }
            }
        }
        Ok(())
    }
    pub(crate) fn has_slices(&self) -> bool {
        let mut tables = self.databases.values().flat_map(|d| d.tables.values());
        tables.any(|t| t.has_slices())
    }
    pub(crate) fn converted(&self) -> bool {
        let mut tables = self.databases.values().flat_map(|d| d.tables.values());
        tables.any(|t| t.converted())
    }
    /// Slices of this node and their rows.
    pub fn slice_totals(&self) -> (u64, u64) {
        let tables = self.databases.values().flat_map(|d| d.tables.values());
        tables
            .map(|t| t.slice_totals())
            .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1))
    }
    fn series(&self) -> impl Iterator<Item = (&String, &crate::table::Table)> {
        self.databases
            .iter()
            .flat_map(|(name, d)| d.tables.values().map(move |t| (name, t)))
            .filter(|(_, t)| t.schema.series)
    }
    fn job(&self, database: &str, table: &crate::table::Table, range: (i64, i64)) -> Option<Job> {
        let day = range.0.div_euclid(DAY);
        Some(Job {
            database: database.into(),
            table: table.schema.name.clone(),
            place: (table.schema.id.clone(), range),
            merge: false,
            work: Work::Range(table.rewrite(day, range, self.index)?),
            rows: Default::default(),
        })
    }
    /// Ranges to move out of the index, oldest first, and whether they are
    /// enough. Changed slices are rewritten when they take a large share of the
    /// index or nothing else is left, those with the most changes first.
    pub(crate) fn plan_moves(&self, limit: Limit, busy: &[Place]) -> (Vec<Job>, bool) {
        self.plan_moves_at(limit, busy, crate::value::now())
    }
    /// The oldest minutes of all tables go first, independent of the table. A
    /// minute that still receives rows would have to be written again soon. It
    /// only moves when the index gets close to its limit.
    fn plan_moves_at(&self, limit: Limit, busy: &[Place], now: i64) -> (Vec<Job>, bool) {
        let size = self.index_size();
        let mut changed = vec![];
        let mut days = BTreeMap::<i64, Vec<_>>::new();
        for (database, t) in self.series() {
            for day in t.days() {
                days.entry(day).or_default().push((database, t));
                let ranges = t.changed_ranges(day, size > limit.high()).into_iter();
                changed.extend(ranges.map(|(range, bytes)| (bytes, range, database, t)));
            }
        }
        let mut replaced: usize = changed.iter().map(|c| c.0).sum();
        let crowded = replaced > limit.0 / 4;
        if size <= limit.high() && !crowded {
            return (vec![], true);
        }
        let urgent = size > limit.urgent();
        let mut need = if size > limit.high() {
            size.saturating_sub(limit.low())
        } else {
            0
        };
        let free = |t: &crate::table::Table, range| {
            let place = (t.schema.id.clone(), range);
            !busy.iter().any(|b| overlaps(b, &place))
        };
        let ready = |end: i64| urgent || end < now.saturating_sub(LATE);
        let mut blocked = false;
        let mut jobs = vec![];
        for (day, tables) in days {
            if need == 0 {
                break;
            }
            let mut minutes = vec![];
            for (i, (_, t)) in tables.iter().enumerate() {
                for (minute, bytes) in t.hot_minutes(day) {
                    let start = minute.saturating_mul(MINUTE);
                    let range = (start, start.saturating_add(MINUTE - 1));
                    if !ready(range.1) {
                        break;
                    }
                    if free(t, range) {
                        minutes.push((minute, Reverse(bytes), i));
                    } else {
                        blocked = true;
                    }
                }
            }
            minutes.sort_unstable();
            // The last minute to move from each table.
            let mut last = BTreeMap::new();
            let mut open = need;
            for (minute, Reverse(bytes), i) in minutes {
                if open == 0 {
                    break;
                }
                last.insert(i, minute);
                open = open.saturating_sub(bytes);
            }
            for (i, minute) in last {
                let (database, t) = tables[i];
                for (range, bytes) in t.hot_ranges(day, minute, usize::MAX, limit.slice()) {
                    if free(t, range) {
                        jobs.extend(self.job(database, t, range));
                        need = need.saturating_sub(bytes);
                    }
                }
            }
        }
        changed.sort_by_key(|c| Reverse(c.0));
        for (bytes, range, database, t) in changed {
            if (need == 0 || !urgent) && !(crowded && replaced > limit.0 / 8) {
                break;
            }
            if !ready(range.1) {
                continue;
            }
            if free(t, range) {
                jobs.extend(self.job(database, t, range));
                need = need.saturating_sub(bytes);
                replaced = replaced.saturating_sub(bytes);
            } else {
                blocked = true;
            }
        }
        // Until the index is close to its limit, the rest can wait for the end
        // of the minute. Do not stop a merge for it.
        (jobs, need == 0 || !(urgent || blocked))
    }
    pub(crate) fn plan_merge(&self, now: SystemTime, today: i64, busy: &[Place]) -> Option<Job> {
        self.series().find_map(|(database, t)| {
            t.days().find_map(|day| {
                let range = t.merge_range(day, today, now)?;
                let place = (t.schema.id.clone(), range);
                if busy.iter().any(|b| overlaps(b, &place)) {
                    return None;
                }
                let job = self.job(database, t, range)?;
                Some(Job { merge: true, ..job })
            })
        })
    }
    /// Days that wait for a file of their month, once nothing else is left to
    /// do for their table.
    pub(crate) fn plan_join(&self, today: i64, busy: &[Place]) -> Option<Job> {
        self.series().find_map(|(database, t)| {
            if busy.iter().any(|b| b.0 == t.schema.id) {
                return None;
            }
            let days = t.join_days(today)?;
            Some(Job {
                database: database.into(),
                table: t.schema.name.clone(),
                place: (t.schema.id.clone(), days.range()),
                merge: true,
                work: Work::Days(days),
                rows: Default::default(),
            })
        })
    }
    /// Put a finished slice in place. False if its range has changed.
    pub(crate) fn swap(&mut self, f: &Finished) -> bool {
        self.databases
            .get_mut(&f.database)
            .and_then(|d| d.tables.get_mut(&f.table))
            .is_some_and(|t| match &f.done {
                Output::Range(r) => t.swap(r),
                Output::Days(d) => t.place_days(d),
            })
    }
}
impl Job {
    /// The UTC day or month, the rows to write and the files they come from.
    fn about(&self) -> (String, u64, usize) {
        let date = crate::value::timestamp(self.place.1.0);
        let (len, (rows, files)) = match &self.work {
            Work::Range(r) => (10, r.size()),
            Work::Days(d) => (7, d.size()),
        };
        let end = date.find('T').unwrap_or(date.len());
        (date[..end - (10 - len)].to_owned(), rows, files)
    }
    pub(crate) fn run(
        &self,
        dir: &std::path::Path,
        installed: u64,
        cancel: &AtomicBool,
    ) -> Result<Finished> {
        let (period, _, files) = self.about();
        let step = |rows| {
            self.rows.store(rows, Ordering::Relaxed);
            #[cfg(feature = "test-controls")]
            crate::faults::slow_merge();
            if cancel.load(Ordering::Acquire) {
                return Err(Error::unavailable("time slice cancelled"));
            }
            Ok(())
        };
        Ok(Finished {
            database: self.database.clone(),
            table: self.table.clone(),
            place: self.place.clone(),
            merge: self.merge,
            period,
            files,
            installed,
            done: match &self.work {
                Work::Range(r) => Output::Range(r.run(dir, &step)?),
                Work::Days(d) => Output::Days(d.run(dir, &step)?),
            },
        })
    }
}
impl Finished {
    /// A snapshot of another node can have replaced the pinned state.
    pub(crate) fn valid(&self, store: &Store) -> bool {
        self.installed == store.installed.load(Ordering::Acquire)
    }
}

async fn write(node: &Replica, job: Job) -> Result<Arc<Finished>> {
    let store = node.store.clone();
    let installed = store.installed.load(Ordering::Acquire);
    tokio::task::spawn_blocking(move || {
        let merge = job.merge;
        let _task = merge.then(|| store.work.compaction.start());
        let cancel = if merge {
            &store.slices.stop_merge
        } else {
            &store.slices.closed
        };
        let begun = Instant::now();
        let f = Arc::new(job.run(&store.disk.tables(), installed, cancel)?);
        #[cfg(feature = "test-controls")]
        if merge {
            crate::faults::crash(crate::faults::SLICE_MERGED);
        }
        let rows = f.done.rows();
        store.slices.finished.lock().push(f.clone());
        tracing::debug!(
            target: "monsterdb::storage",
            table = job.table,
            rows,
            files = f.done.blocks().len(),
            merge,
            seconds = begun.elapsed().as_secs_f64(),
            "wrote a time slice"
        );
        Ok(f)
    })
    .await
    .map_err(Error::internal)?
}
/// Request checkpoints until one has taken the given slices.
async fn publish(node: &Replica, mine: &[Arc<Finished>]) -> std::io::Result<()> {
    let mut asked: Option<Instant> = None;
    loop {
        let waiting = {
            let open = node.store.slices.finished.lock();
            open.iter().any(|f| mine.iter().any(|m| Arc::ptr_eq(f, m)))
        };
        if !waiting {
            return Ok(());
        }
        if asked.is_none_or(|t| t.elapsed() >= Duration::from_secs(1)) {
            node.raft
                .trigger()
                .snapshot()
                .await
                .map_err(std::io::Error::other)?;
            asked = Some(Instant::now());
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// Move the oldest rows out of the index whenever it approaches its limit.
pub async fn keep_limit(node: Replica) -> std::io::Result<()> {
    let store = node.store.clone();
    let limit = Limit(store.disk.index_limit);
    // A merge is added to the waiting ones before it is no longer running.
    let blocked = || {
        let merging = store.slices.merging.lock().clone();
        let waiting = store.slices.waiting();
        let busy = merging.iter().cloned().chain(places(&waiting));
        let busy = busy.collect::<Vec<_>>();
        (merging, waiting, busy)
    };
    crate::cold::set_cache(limit.cache());
    if store.state.load().converted() {
        // Loading has already moved rows. Make this permanent at once.
        node.raft
            .trigger()
            .snapshot()
            .await
            .map_err(std::io::Error::other)?;
    }
    loop {
        sleep(Duration::from_millis(100)).await;
        let (mut merging, mut waiting, mut busy) = blocked();
        let mut state = store.state.load_full();
        let (mut jobs, mut enough) = state.plan_moves(limit, &busy);
        if !enough && !waiting.is_empty() {
            // Rows between or in combined slices leave the index with them.
            drop(state);
            publish(&node, &waiting).await?;
            (merging, waiting, busy) = blocked();
            state = store.state.load_full();
            (jobs, enough) = state.plan_moves(limit, &busy);
        }
        if !enough && merging.is_some() {
            // Memory matters more than the work of a running merge.
            store.slices.stop_merge.store(true, Ordering::Release);
            jobs = state
                .plan_moves(limit, &places(&waiting).collect::<Vec<_>>())
                .0;
        }
        drop(state);
        if jobs.is_empty() {
            continue;
        }
        *store.slices.moving.lock() = jobs.iter().map(|j| j.place.clone()).collect();
        let mut done = vec![];
        let mut failed = None;
        for job in jobs {
            match write(&node, job).await {
                Ok(f) => done.push(f),
                Err(e) => {
                    failed = Some(e);
                    break;
                }
            }
        }
        publish(&node, &done).await?;
        store.slices.moving.lock().clear();
        if let Some(e) = failed {
            tracing::warn!("cannot move rows out of the memory index: {e}");
            sleep(Duration::from_secs(5)).await;
        }
    }
}

/// Combine small slices and turn finished days into slices, one range at a time.
/// The results wait for the next checkpoint, while other ranges can already be
/// combined.
pub async fn merge(node: Replica) -> std::io::Result<()> {
    let store = node.store.clone();
    let mut pause = Duration::from_secs(1);
    loop {
        sleep(pause).await;
        pause = Duration::from_secs(1);
        let waiting = store.slices.waiting();
        let (job, pending) = {
            let moving = store.slices.moving.lock();
            let busy = moving.iter().cloned().chain(places(&waiting));
            let busy = busy.collect::<Vec<_>>();
            let today = crate::value::now().div_euclid(DAY);
            let state = store.state.load_full();
            let manual = store.slices.manual.load(Ordering::Acquire);
            let plan = || {
                let job = state.plan_merge(SystemTime::now(), today, &busy);
                job.or_else(|| state.plan_join(today, &busy))
            };
            let job = (!manual).then(plan).flatten();
            *store.slices.merging.lock() = job.as_ref().map(|j| j.place.clone());
            (job, state.pending_bytes)
        };
        // Without pending rows, first combine whatever is left.
        let quiet = pending == 0 && job.is_none();
        if due(&waiting, quiet, WAITING_BYTES) {
            publish(&node, &waiting).await?;
        }
        let Some(job) = job else { continue };
        let closed = store.slices.closed.load(Ordering::Acquire);
        store.slices.stop_merge.store(closed, Ordering::Release);
        let (period, total, files) = job.about();
        *store.slices.running.lock() = Some(Running {
            table: job.place.0.clone(),
            period,
            started: crate::value::now(),
            files,
            total,
            rows: job.rows.clone(),
        });
        let result = write(&node, job).await;
        *store.slices.running.lock() = None;
        *store.slices.merging.lock() = None;
        if let Err(e) = result
            && !store.slices.stop_merge.load(Ordering::Acquire)
        {
            tracing::warn!("cannot merge time slices: {e}");
            pause = Duration::from_secs(30);
        } else {
            // Many tables can have a finished day at the same time.
            pause = Duration::from_millis(100);
        }
    }
}

/// Slow down writes that would let the index grow beyond its limit, and refuse
/// them once memory is really at risk.
pub(crate) async fn admit(store: &Store, refuse: bool) -> Result<()> {
    const LONGEST: Duration = Duration::from_secs(5);
    let limit = store.disk.index_limit;
    let begin = limit / 10 * 9;
    let started = Instant::now();
    loop {
        let size = store.state.load().index_size();
        if size < begin {
            return Ok(());
        }
        let wait = if size < limit {
            Duration::from_millis(200).mul_f64((size - begin) as f64 / (limit - begin) as f64)
        } else {
            LONGEST
        };
        if started.elapsed() >= wait {
            if refuse && size > limit / 4 * 5 {
                return Err(Error::new(
                    "53300",
                    "the memory index is full, retry later or raise index_memory_bytes",
                ));
            }
            return Ok(());
        }
        sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest;

    /// Combined slices of several tables share one checkpoint.
    #[test]
    fn combined_slices_wait_for_a_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let run = |job: Job| Arc::new(job.run(dir.path(), 0, &AtomicBool::new(false)).unwrap());
        let mut state = State::initial("lab");
        let lines = (0..8)
            .flat_map(|minute| ["a", "b"].map(|table| format!("{table} v=1 {}", minute * 60)))
            .collect::<Vec<_>>()
            .join("\n");
        let cmd = ingest::prepare(&state, "lab", &lines, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let slices = Slices::default();
        for job in state.plan_moves(Limit(1), &[]).0 {
            let moved = run(job);
            assert!(state.swap(&moved));
            slices.finished.lock().push(moved);
        }
        assert_eq!(state.slice_totals(), (16, 16));
        assert!(slices.waiting().is_empty(), "moved rows never wait");
        slices.finished.lock().clear();
        state = state.checkpoint(dir.path(), false).unwrap().0;

        // A waiting slice blocks its own range, but not those of other tables.
        let plan = |state: &State| {
            let busy = places(&slices.waiting()).collect::<Vec<_>>();
            state.plan_merge(SystemTime::now(), 5, &busy)
        };
        for count in 1..=2 {
            let merged = run(plan(&state).unwrap());
            slices.finished.lock().push(merged);
            assert_eq!(slices.waiting().len(), count);
        }
        assert!(plan(&state).is_none());

        let waiting = slices.waiting();
        assert!(!due(&waiting, false, u64::MAX));
        assert!(due(&waiting, true, u64::MAX));
        assert!(due(&waiting, false, 1), "too much disk space");
        assert!(!due(&[], true, 0));

        for merged in &waiting {
            assert!(state.swap(merged));
        }
        let (saved, _) = state.checkpoint(dir.path(), false).unwrap();
        assert_eq!(saved.slice_totals(), (2, 16));
    }

    /// Three tables with one row per second from the start of an hour.
    fn live(seconds: i64) -> State {
        let mut state = State::initial("lab");
        let lines = (0..seconds)
            .flat_map(|s| ["a", "b", "c"].map(|table| format!("{table} v=1 {s}")))
            .collect::<Vec<_>>()
            .join("\n");
        let cmd = ingest::prepare(&state, "lab", &lines, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        state
    }
    fn moves(jobs: &[Job]) -> Vec<(&str, i64, i64)> {
        let minutes = |j: &Job| (j.place.1.0 / MINUTE, j.place.1.1 / MINUTE);
        jobs.iter()
            .map(|j| (&j.table[..], minutes(j).0, minutes(j).1))
            .collect()
    }

    #[test]
    fn oldest_minutes_of_all_tables_move_first() {
        let state = live(600);
        let size = state.index_size();
        // Almost half has to go. This is more than all rows of one table.
        let limit = Limit(size * 10 / 9 + 64);
        let need = size - limit.low();
        let (jobs, enough) = state.plan_moves_at(limit, &[], i64::MAX);
        assert!(enough);
        let moved = moves(&jobs);
        for table in ["a", "b", "c"] {
            let mine = moved.iter().filter(|m| m.0 == table).collect::<Vec<_>>();
            assert_eq!(mine[0].1, 0, "{moved:?}");
            let last = mine.iter().map(|m| m.2).max().unwrap();
            // The tables differ by one minute at most.
            let expected = (need * 10 / size) as i64;
            assert!((expected - 1..=expected).contains(&last), "{moved:?}");
        }
    }

    #[test]
    fn appends_inside_a_sliced_minute_wait_for_index_pressure() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let write = |state: &mut State, lines: &str| {
            let cmd = ingest::prepare(state, "lab", lines, "s", 0).unwrap();
            state.apply(&cmd, state.index + 1).unwrap();
        };
        // The last series in key order does not have the newest time.
        write(&mut state, "m,k=a v=1 20\nm,k=b v=2 10");
        let jobs = state.plan_moves(Limit(1), &[]).0;
        assert_eq!(jobs.len(), 1);
        let moved = jobs[0].run(dir.path(), 0, &AtomicBool::new(false)).unwrap();
        assert!(state.swap(&moved));
        write(&mut state, "m,k=a v=3 21\nm,k=b v=4 22");
        let size = state.index_size();
        let plan = |s: &State, bytes| s.plan_moves_at(Limit(bytes), &[], i64::MAX).0.len();
        // Half full: the two indexed points are both newer than the slice.
        assert_eq!(plan(&state, size * 2), 0);
        // Above the high mark, the same minute must be eligible again.
        assert_eq!(plan(&state, size), 1);
        // A correction at exactly the stored maximum counts as overlap.
        write(&mut state, "m,k=a v=5 20");
        assert_eq!(plan(&state, state.index_size() * 2), 1);
    }

    #[test]
    fn current_minute_moves_only_close_to_the_limit() {
        // Minute 1 is still being written.
        let state = live(90);
        let size = state.index_size();
        let now = 90_000_000_000;
        let plan = |limit, now| {
            let (jobs, enough) = state.plan_moves_at(Limit(limit), &[], now);
            let last = moves(&jobs).iter().map(|m| m.2).max();
            (last, enough)
        };
        // Between 75% and 87.5% of the limit.
        assert_eq!(plan(size * 5 / 4, now), (Some(0), true));
        // Late rows of a minute that has just ended are still expected.
        assert_eq!(plan(size * 5 / 4, MINUTE + LATE / 2), (None, true));
        // Nearly full. The first minute alone is not enough.
        assert_eq!(plan(size / 2, now), (Some(1), true));
    }
}
