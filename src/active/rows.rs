//! Ordinary SQL uses whole-row last-writer-wins. Each transaction has one
//! portable timestamp, while its local MVCC index still protects snapshots.
//! An incoming older transaction can lose some keys and win the others.
use super::{Cut, Frame};
use crate::{
    engine::{Change, Command, State},
    error::{Error, Result},
};
use imbl::OrdMap;
use serde::{Deserialize, Serialize};

/// Physical UTC nanoseconds, then a logical counter. Tick only from the
/// replicated command and applied heads, never from the clock during replay.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Clock {
    pub physical: i64,
    pub logical: u64,
}
impl Clock {
    pub(super) fn tick(heads: &Cut, issued: i64) -> Result<Self> {
        let last = heads[0].clock.max(heads[1].clock);
        if issued > last.physical {
            return Ok(Self {
                physical: issued,
                logical: 0,
            });
        }
        let logical = last
            .logical
            .checked_add(1)
            .ok_or_else(|| Error::limit("active-active writer clock exhausted"))?;
        Ok(Self {
            physical: last.physical,
            logical,
        })
    }
}

/// A tie between independent writers always goes to the higher writer ID.
type Stamp = (Clock, u64);
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Version {
    stamp: Stamp,
    keys: u64,
}

/// Reuse the local version already stored for every row (including deletes).
/// Store one stamp per live SQL commit that can still see an older message.
/// A multi-row INSERT need not duplicate a version map for all of its keys.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct SqlHistory {
    versions: OrdMap<u64, Version>,
    pub skipped: u64,
}

impl SqlHistory {
    pub(crate) fn stamp(&self, index: u64) -> Option<Stamp> {
        self.versions.get(&index).map(|v| v.stamp)
    }
    pub(crate) fn len(&self) -> usize {
        self.versions.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.versions.is_empty()
    }

    pub(super) fn merge(
        &mut self,
        state: &State,
        cmd: &mut Command,
        frame: &Frame,
        local: bool,
        other: Clock,
    ) -> Result<()> {
        let stamp = (frame.end.clock, frame.writer);
        let mut keys = 0;
        for change in &mut cmd.changes {
            let Change::Write { table, rows, .. } = change else {
                continue;
            };
            let t = state.table(&cmd.db, table)?;
            if t.schema.series {
                continue;
            }
            // One atomic State::apply publishes all winning rows together.
            // The producer has already evaluated predicates and expressions.
            // Never run UPDATE or DELETE predicates on the receiver's data.
            for row in rows.iter() {
                let prior = t.version(&row.key);
                let Some(v) = self.versions.get_mut(&prior) else {
                    keys += 1;
                    continue;
                };
                if v.stamp >= stamp {
                    if local {
                        return Err(Error::internal("local SQL clock regressed"));
                    }
                    self.skipped = self.skipped.saturating_add(1);
                    continue;
                }
                keys += 1;
                v.keys = v
                    .keys
                    .checked_sub(1)
                    .ok_or_else(|| Error::invalid("invalid SQL row reference count"))?;
                if v.keys == 0 {
                    self.versions.remove(&prior);
                }
            }
            if !local {
                rows.retain(|row| {
                    self.stamp(t.version(&row.key))
                        .is_none_or(|old| old < stamp)
                });
            }
        }
        if keys != 0 && stamp.0 > other {
            self.versions.insert(state.index, Version { stamp, keys });
        }
        Ok(())
    }

    /// The two origin streams are contiguous and each clock increases
    /// strictly. No future arrival can precede either stream's last clock
    /// on that stream. Below their minimum, even tombstones need no stamp.
    /// Only commits advancing the higher clock entered the map, so local
    /// index order is also timestamp order. No wall-time TTL or ACK guess.
    pub(super) fn retire(&mut self, heads: &Cut) {
        let floor = heads[0].clock.min(heads[1].clock);
        while let Some((&index, v)) = self.versions.iter().next() {
            if v.stamp.0 > floor {
                break;
            }
            self.versions.remove(&index);
        }
    }

    pub(super) fn validate(&self, heads: &Cut, index: u64) -> Result<()> {
        let mut last = heads[0].clock.min(heads[1].clock);
        for (&version, v) in &self.versions {
            let (clock, writer) = v.stamp;
            if version == 0
                || version > index
                || v.keys == 0
                || !(1..=2).contains(&writer)
                || clock <= last
                || clock > heads[(writer - 1) as usize].clock
            {
                return Err(Error::invalid("invalid active-active SQL version history"));
            }
            last = clock;
        }
        Ok(())
    }
}
