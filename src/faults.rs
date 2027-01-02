//! Test-only failure boundaries. The production binary excludes this module.
//! The HTTP controls are additionally gated by a loopback-only configuration.
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, Ordering};

static ARMED: AtomicU8 = AtomicU8::new(0);
/// Shift this process's UTC clock without touching the host.
static CLOCK: AtomicI64 = AtomicI64::new(0);
/// Make every comparison batch take a second.
static SLOW_HASH: AtomicBool = AtomicBool::new(false);
pub fn slow_hash() {
    if SLOW_HASH.load(Ordering::Acquire) {
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}
/// Spend a second on every file of a snapshot installation, one at a time.
static SLOW_VERIFY: AtomicBool = AtomicBool::new(false);
static VERIFYING: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
pub fn slow_verify() {
    if SLOW_VERIFY.load(Ordering::Acquire) {
        let _one = VERIFYING.lock();
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}
/// Load the files of a starting server one at a time. HTTP controls are not
/// open yet, so the delay in milliseconds comes from the environment.
pub fn slow_start() {
    static DELAY: std::sync::LazyLock<Option<u64>> =
        std::sync::LazyLock::new(|| std::env::var("MDB_SLOW_START_MS").ok()?.parse().ok());
    if let Some(ms) = *DELAY {
        let _one = VERIFYING.lock();
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
}
/// Slow down every step of a manual compaction.
static SLOW_COMPACT: AtomicBool = AtomicBool::new(false);
pub fn slow_compact() {
    if SLOW_COMPACT.load(Ordering::Acquire) {
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}
/// Slow down every step of an automatic merge.
static SLOW_MERGE: AtomicBool = AtomicBool::new(false);
pub fn slow_merge() {
    if SLOW_MERGE.load(Ordering::Acquire) {
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
}
/// Pretend to be another build.
static OTHER_VERSION: AtomicBool = AtomicBool::new(false);
pub fn other_version() -> bool {
    OTHER_VERSION.load(Ordering::Acquire)
}
pub fn clock_offset() -> i64 {
    CLOCK.load(Ordering::Acquire)
}
pub const FOOTER: u8 = 1;
pub const MANIFEST: u8 = 2;
pub const PUBLISHED: u8 = 3;
pub const ACK: u8 = 4;
pub const NO_SPACE: u8 = 5;
pub const SNAPSHOT: u8 = 6;
pub const PAIR_INTENT: u8 = 7;
pub const PAIR_FENCE: u8 = 8;
pub const PAIR_SETTLED: u8 = 9;
pub const PAIR_PROMOTE: u8 = 10;
pub const PAIR_ARCHIVE: u8 = 11;
pub const ACTIVE_RECEIVE: u8 = 12;
pub const GRAPH_CATALOG: u8 = 13;
pub const GRAPH_ROW: u8 = 14;
pub const SLICE_MERGED: u8 = 15;
pub const SLICE_FULL: u8 = 16;
pub const COMPACTED: u8 = 17;
// In one slice, stop after a specific numbered file. Use small files only
// while this fault is armed, so regular benchmarks use production sizes.
static SLICE_FILE: AtomicU8 = AtomicU8::new(0);
pub fn slice_file() -> u8 {
    SLICE_FILE.load(Ordering::Acquire)
}
pub fn arm(action: &str) -> bool {
    for (flag, on, off) in [
        (&SLOW_HASH, "slow-hash", "fast-hash"),
        (&SLOW_VERIFY, "slow-verify", "fast-verify"),
        (&SLOW_COMPACT, "slow-compact", "fast-compact"),
        (&SLOW_MERGE, "slow-merge", "fast-merge"),
        (&OTHER_VERSION, "other-version", "own-version"),
    ] {
        if action == on || action == off {
            flag.store(action == on, Ordering::Release);
            return true;
        }
    }
    let offset = match action {
        "clock-forward" => Some(3_600_000_000_000),
        "clock-reset" => Some(0),
        _ => None,
    };
    if let Some(offset) = offset {
        CLOCK.store(offset, Ordering::Release);
        return true;
    }
    if let Some(number) = action.strip_prefix("crash-slice-file-") {
        let Ok(file @ 1..) = number.parse::<u8>() else {
            return false;
        };
        ARMED.store(0, Ordering::Release);
        SLICE_FILE.store(file, Ordering::Release);
        return true;
    }
    let code = match action {
        "crash-slice-merge" => SLICE_MERGED,
        "fail-slice-full" => SLICE_FULL,
        "crash-after-compact" => COMPACTED,
        "crash-before-footer" => FOOTER,
        "crash-before-manifest" => MANIFEST,
        "crash-after-manifest" => PUBLISHED,
        "crash-before-response" => ACK,
        "fail-flush" => NO_SPACE,
        "crash-in-snapshot" => SNAPSHOT,
        "crash-pair-intent" => PAIR_INTENT,
        "crash-pair-fence" => PAIR_FENCE,
        "crash-pair-settled" => PAIR_SETTLED,
        "crash-pair-promote" => PAIR_PROMOTE,
        "crash-pair-archive" => PAIR_ARCHIVE,
        "crash-active-receive" => ACTIVE_RECEIVE,
        "crash-graph-catalog" => GRAPH_CATALOG,
        "crash-graph-row" => GRAPH_ROW,
        "disarm" => 0,
        _ => return false,
    };
    SLICE_FILE.store(0, Ordering::Release);
    ARMED.store(code, Ordering::Release);
    true
}
pub fn take(point: u8) -> bool {
    ARMED
        .compare_exchange(point, 0, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
}
pub fn crash(point: u8) {
    if take(point) {
        tracing::warn!(point, "injected process failure");
        std::process::exit(86);
    }
}
