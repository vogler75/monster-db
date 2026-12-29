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
    table::{Rewrite, Rewritten},
};
use parking_lot::Mutex;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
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

type Place = (String, (i64, i64));
pub(crate) struct Job {
    database: String,
    table: String,
    place: Place,
    merge: bool,
    rewrite: Rewrite,
}
pub(crate) struct Finished {
    database: String,
    table: String,
    place: Place,
    merge: bool,
    installed: u64,
    pub done: Rewritten,
}

#[derive(Default)]
pub(crate) struct Slices {
    /// Written slices for the next checkpoint.
    pub finished: Mutex<Vec<Arc<Finished>>>,
    merging: Mutex<Option<Place>>,
    moving: Mutex<Vec<Place>>,
    stop_merge: AtomicBool,
    closed: AtomicBool,
}
impl Slices {
    /// Let running background work end soon.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.stop_merge.store(true, Ordering::Release);
    }
    /// Combined slices that no checkpoint has taken yet. Read them before the
    /// state, which has them in place once they are gone from here.
    fn waiting(&self) -> Vec<Arc<Finished>> {
        let finished = self.finished.lock();
        finished.iter().filter(|f| f.merge).cloned().collect()
    }
}
/// Whether to request a checkpoint for combined slices now. On a quiet node it
/// writes no other files, and no regular checkpoint would follow.
fn due(waiting: &[Arc<Finished>], quiet: bool, limit: u64) -> bool {
    let files = waiting.iter().flat_map(|f| &f.done.slice.blocks);
    !waiting.is_empty() && (quiet || files.map(|b| b.meta.size).sum::<u64>() >= limit)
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
            rewrite: table.rewrite(day, range, self.index)?,
        })
    }
    /// Ranges to move out of the index, oldest first, and whether they are
    /// enough. Changed slices are rewritten when they take a large share of the
    /// index or nothing else is left, those with the most changes first.
    pub(crate) fn plan_moves(&self, limit: Limit, busy: &[Place]) -> (Vec<Job>, bool) {
        let size = self.index_size();
        let mut changed = vec![];
        let mut days = vec![];
        for (database, t) in self.series() {
            for day in t.days() {
                days.push((day, database, t));
                let ranges = t.changed_ranges(day).into_iter();
                changed.extend(ranges.map(|(range, bytes)| (bytes, range, database, t)));
            }
        }
        let mut replaced: usize = changed.iter().map(|c| c.0).sum();
        let crowded = replaced > limit.0 / 4;
        if size <= limit.high() && !crowded {
            return (vec![], true);
        }
        let mut need = if size > limit.high() {
            size.saturating_sub(limit.low())
        } else {
            0
        };
        let free = |t: &crate::table::Table, range| {
            let place = (t.schema.id.clone(), range);
            !busy.iter().any(|b| overlaps(b, &place))
        };
        let mut jobs = vec![];
        days.sort_by_key(|d| d.0);
        for (day, database, t) in days {
            if need == 0 {
                break;
            }
            for (range, bytes) in t.hot_ranges(day, need, limit.slice()) {
                if free(t, range) {
                    jobs.extend(self.job(database, t, range));
                    need = need.saturating_sub(bytes);
                }
            }
        }
        changed.sort_by_key(|c| std::cmp::Reverse(c.0));
        for (bytes, range, database, t) in changed {
            if need == 0 && !(crowded && replaced > limit.0 / 8) {
                break;
            }
            if free(t, range) {
                jobs.extend(self.job(database, t, range));
                need = need.saturating_sub(bytes);
                replaced = replaced.saturating_sub(bytes);
            }
        }
        (jobs, need == 0)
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
    /// Put a finished slice in place. False if its range has changed.
    pub(crate) fn swap(&mut self, f: &Finished) -> bool {
        self.databases
            .get_mut(&f.database)
            .and_then(|d| d.tables.get_mut(&f.table))
            .is_some_and(|t| t.swap(&f.done))
    }
}
impl Job {
    pub(crate) fn run(
        &self,
        dir: &std::path::Path,
        installed: u64,
        cancel: &AtomicBool,
    ) -> Result<Finished> {
        Ok(Finished {
            database: self.database.clone(),
            table: self.table.clone(),
            place: self.place.clone(),
            merge: self.merge,
            installed,
            done: self.rewrite.run(dir, cancel)?,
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
        let rows = f.done.slice.meta.rows;
        store.slices.finished.lock().push(f.clone());
        tracing::debug!(
            target: "monsterdb::storage",
            table = job.table,
            rows,
            files = f.done.slice.blocks.len(),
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

/// Combine small slices, one range at a time. The results wait for the next
/// checkpoint, while other ranges can already be combined.
pub async fn merge(node: Replica) -> std::io::Result<()> {
    let store = node.store.clone();
    loop {
        sleep(Duration::from_secs(1)).await;
        let waiting = store.slices.waiting();
        let (job, pending) = {
            let moving = store.slices.moving.lock();
            let busy = moving.iter().cloned().chain(places(&waiting));
            let busy = busy.collect::<Vec<_>>();
            let today = crate::value::now().div_euclid(DAY);
            let state = store.state.load_full();
            let job = state.plan_merge(SystemTime::now(), today, &busy);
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
        let result = write(&node, job).await;
        *store.slices.merging.lock() = None;
        if let Err(e) = result
            && !store.slices.stop_merge.load(Ordering::Acquire)
        {
            tracing::warn!("cannot merge time slices: {e}");
            sleep(Duration::from_secs(30)).await;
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
}
