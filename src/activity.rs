//! Node-local work only. Never replicated or persisted in the state machine.
use parking_lot::Mutex;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Default)]
pub(crate) struct Background {
    pub verifying: Task,
    pub checking_files: Task,
    pub checkpoint: Task,
    pub compaction: Task,
    pub install: Task,
    // One background index builder per node, processing one table at a time.
    pub tags: Mutex<Option<TagBuild>>,
}

pub(crate) struct TagBuild {
    pub database: String,
    pub table: String,
    pub started: i64,
    pub segments: usize,
    pub done: usize,
}

// Hold a guard for the actual operation, including blocking pool work.
// A counter handles overlapping operations and early returns without
// a finished task clearing the flag of one still running.
#[derive(Default)]
pub(crate) struct Task(Arc<AtomicUsize>);
pub(crate) struct Running(Arc<AtomicUsize>);
impl Task {
    pub fn start(&self) -> Running {
        self.0.fetch_add(1, Ordering::Relaxed);
        Running(self.0.clone())
    }
    pub fn active(&self) -> bool {
        self.0.load(Ordering::Relaxed) != 0
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Steps of a server start before the database accepts requests.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug, serde::Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Phase {
    /// Open the data directory and check the Raft log.
    #[default]
    Opening,
    /// Check the Parquet files and build the key index.
    LoadingFiles,
    /// Look for leftover files of an interrupted run.
    CheckingLeftovers,
    /// Start Raft and apply the log entries after the last checkpoint.
    ApplyingLog,
}
#[derive(Clone, Copy, Default)]
struct Loading {
    phase: Phase,
    quick: bool,
    files: u64,
    total_files: u64,
    bytes: u64,
    total_bytes: u64,
}
/// Progress of a server start, shown in the console until the node is open.
pub struct Startup {
    begun: std::time::Instant,
    loading: Mutex<Loading>,
}
impl Default for Startup {
    fn default() -> Self {
        Self {
            begun: std::time::Instant::now(),
            loading: Default::default(),
        }
    }
}
impl Startup {
    pub(crate) fn enter(&self, phase: Phase) {
        self.loading.lock().phase = phase;
    }
    /// Begin with the files. `done` and `total` count files and bytes.
    pub(crate) fn load(&self, quick: bool, done: (u64, u64), total: (u64, u64)) {
        *self.loading.lock() = Loading {
            phase: Phase::LoadingFiles,
            quick,
            files: done.0,
            total_files: total.0,
            bytes: done.1,
            total_bytes: total.1,
        };
    }
    /// Count a checked file. Returns the files and bytes so far.
    pub(crate) fn advance(&self, size: u64) -> (u64, u64) {
        let mut l = self.loading.lock();
        l.files += 1;
        l.bytes += size;
        (l.files, l.bytes)
    }
    /// The share alone reveals nothing about the stored data. Only callers with
    /// access to the console may see `details`.
    pub(crate) fn view(&self, details: bool) -> serde_json::Value {
        let l = *self.loading.lock();
        let mut view = serde_json::json!({
            "phase": l.phase,
            "percent": (l.phase == Phase::LoadingFiles)
                .then(|| (l.bytes * 100).checked_div(l.total_bytes).unwrap_or(100)),
            "elapsedSeconds": self.begun.elapsed().as_secs(),
        });
        if details {
            view["verification"] = if l.quick { "quick" } else { "full" }.into();
            view["files"] = l.files.into();
            view["totalFiles"] = l.total_files.into();
            view["bytes"] = l.bytes.into();
            view["totalBytes"] = l.total_bytes.into();
        }
        view
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn startup_hides_file_counts_without_access() {
        let start = Startup::default();
        assert!(start.view(false)["percent"].is_null());
        start.load(true, (1, 10), (3, 200));
        assert_eq!(start.advance(90), (2, 100));
        let view = start.view(false);
        assert_eq!(view["phase"], "LOADING_FILES");
        assert_eq!(view["percent"], 50);
        assert!(view.get("totalFiles").is_none() && view.get("totalBytes").is_none());
        let view = start.view(true);
        assert_eq!(
            (&view["files"], &view["totalFiles"]),
            (&2.into(), &3.into())
        );
        start.enter(Phase::ApplyingLog);
        assert!(start.view(true)["percent"].is_null());
    }
    use super::*;
    #[test]
    fn overlapping_checks_report_until_last_worker_exits() {
        let task = Task::default();
        assert!(!task.active());
        let first = task.start();
        let second = task.start();
        drop(first);
        assert!(task.active());
        drop(second);
        assert!(!task.active());
    }
}
