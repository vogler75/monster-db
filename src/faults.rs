//! Test-only failure boundaries. The production binary excludes this module.
//! The HTTP controls are additionally gated by a loopback-only configuration.
use std::sync::atomic::{AtomicU8, Ordering};

static ARMED: AtomicU8 = AtomicU8::new(0);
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
pub const ACTIVE_RESERVE: u8 = 13;
pub fn arm(action: &str) -> bool {
    let code = match action {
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
        "crash-active-reserve" => ACTIVE_RESERVE,
        "disarm" => 0,
        _ => return false,
    };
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
