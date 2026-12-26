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

#[cfg(test)]
mod tests {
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
