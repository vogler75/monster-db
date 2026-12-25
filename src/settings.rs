//! Single source of truth for replicated settings, validation and the dashboard.
use crate::error::{Error, Result};
use std::collections::BTreeMap;

pub struct Spec {
    pub key: &'static str,
    pub node: bool,
    pub default: u64,
    pub min: u64,
    pub max: u64,
}
pub const SPECS: &[Spec] = &[
    Spec {
        key: "QUERY_TIMEOUT_MS",
        node: false,
        default: 30_000,
        min: 100,
        max: 300_000,
    },
    Spec {
        key: "MAX_QUERY_ROWS",
        node: false,
        default: 100_000,
        min: 1,
        max: 250_000,
    },
    Spec {
        key: "FLUSH_BATCH_BYTES",
        node: true,
        default: 16 << 20,
        min: 64 << 10,
        max: 128 << 20,
    },
    Spec {
        key: "COMPACTION_WORKERS",
        node: true,
        default: 1,
        min: 1,
        max: 8,
    },
];
pub fn validate(node: u64, values: &BTreeMap<String, u64>) -> Result<()> {
    if values.is_empty() {
        return Err(Error::invalid("no setting changes"));
    }
    for (key, value) in values {
        let s = SPECS
            .iter()
            .find(|s| s.key == key && s.node == (node != 0))
            .ok_or_else(|| Error::invalid(format!("invalid setting or scope for {key}")))?;
        if !(s.min..=s.max).contains(value) {
            return Err(Error::invalid(format!(
                "{key} must be between {} and {}",
                s.min, s.max
            )));
        }
    }
    Ok(())
}
