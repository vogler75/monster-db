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
pub fn arm(action: &str) -> bool {
    let code = match action {
        "crash-before-footer" => FOOTER,
        "crash-before-manifest" => MANIFEST,
        "crash-after-manifest" => PUBLISHED,
        "crash-before-response" => ACK,
        "fail-flush" => NO_SPACE,
        "crash-in-snapshot" => SNAPSHOT,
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
