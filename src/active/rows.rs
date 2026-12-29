//! Ordinary SQL uses whole-row last-writer-wins. Each transaction has one
//! portable timestamp, while its local MVCC index still protects snapshots.
//! An incoming older transaction can lose some keys and win the others.
use super::{Cut, Frame};
use crate::{
    engine::{Change, Command, State},
    error::{Error, Result},
    schema::{Key, Role, Schema},
    value::Value,
};
use imbl::{OrdMap, OrdSet};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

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
/// Store one stamp per live commit that can still see an older message.
/// A multi-row INSERT need not duplicate a version map for all of its keys.
/// Measurements share this history. All fields of a
/// point normally come from the commit in its row version. Only a point whose
/// fields come from different commits needs a stamp for each field.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct SqlHistory {
    versions: OrdMap<u64, Version>,
    pub skipped: u64,
    #[serde(default)]
    pub skipped_fields: u64,
    #[serde(default)]
    mixed: OrdMap<Arc<Place>, Arc<Fields>>,
    /// Mixed points by their newest stamp.
    #[serde(default)]
    expiry: OrdSet<(Stamp, Arc<Place>)>,
}
/// Database, table and key of a point.
pub(super) type Place = (String, String, Key);
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Fields {
    /// Column, stamp and whether the value is an explicit NULL.
    stamps: Vec<(usize, Stamp, bool)>,
    /// Another field has a value older than anything that can still arrive.
    older: bool,
}
fn newest(fields: &Fields) -> Result<Stamp> {
    fields
        .stamps
        .iter()
        .map(|f| f.1)
        .max()
        .ok_or_else(|| Error::invalid("empty active-active field history"))
}
/// The incoming batch of a merge.
pub(super) struct Incoming {
    pub stamp: Stamp,
    /// Newest applied clock of the other writer.
    other: Clock,
    pub local: bool,
    /// Points that use the row version of this commit for all fields.
    uniform: u64,
}
impl Incoming {
    pub(super) fn new(frame: &Frame, other: Clock, local: bool) -> Self {
        Self {
            stamp: (frame.end.clock, frame.writer),
            other,
            local,
            uniform: 0,
        }
    }
}

impl SqlHistory {
    pub(crate) fn stamp(&self, index: u64) -> Option<Stamp> {
        self.versions.get(&index).map(|v| v.stamp)
    }
    pub(crate) fn len(&self) -> usize {
        self.versions.len() + self.mixed.len()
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
            if table == crate::graph::REGISTRY
                && !state.database(&cmd.db)?.tables.contains_key(table)
            {
                // First-use provisioning occurs in this same atomic command.
                keys += rows.len() as u64;
                continue;
            }
            let t = state.table(&cmd.db, table)?;
            if t.schema.series {
                continue;
            }
            // One atomic State::apply publishes all winning rows together.
            // The producer has already evaluated predicates and expressions.
            // Never run UPDATE or DELETE predicates on the receiver's data.
            for row in rows.iter() {
                let prior = t.version(&row.key)?;
                let Some(v) = self.versions.get(&prior) else {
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
                self.release(prior)?;
            }
            if !local {
                let prior = t.prior(rows.iter().map(|r| &r.key))?;
                rows.retain(|row| {
                    self.stamp(t.version_with(&prior, &row.key))
                        .is_none_or(|old| old < stamp)
                });
            }
        }
        if keys != 0 && stamp.0 > other {
            self.versions.insert(state.index, Version { stamp, keys });
        }
        Ok(())
    }

    /// One row no longer refers to this commit.
    fn release(&mut self, index: u64) -> Result<()> {
        if let Some(v) = self.versions.get_mut(&index) {
            v.keys = v
                .keys
                .checked_sub(1)
                .ok_or_else(|| Error::invalid("invalid SQL row reference count"))?;
            if v.keys == 0 {
                self.versions.remove(&index);
            }
        }
        Ok(())
    }

    /// Return the supplied fields that are newer than the stored ones and
    /// remember their order. `row` is the stored point with its row version.
    pub(super) fn observe(
        &mut self,
        s: &Schema,
        place: Place,
        row: Option<(u64, &[Value])>,
        fields: &[usize],
        values: &[Value],
        batch: &mut Incoming,
    ) -> Result<Vec<usize>> {
        let mixed = if row.is_some() {
            self.mixed.get_key_value(&place)
        } else {
            None
        }
        .map(|(k, v)| (k.clone(), v.clone()));
        let common = match (&mixed, row) {
            (None, Some((version, _))) => self.stamp(version),
            _ => None,
        };
        let known = |i: usize| match (&mixed, row) {
            (Some((_, m)), _) => m.stamps.iter().find(|f| f.0 == i).map(|f| f.1),
            (None, Some((_, row))) if row[i] != Value::Null => common,
            _ => None,
        };
        let winners = fields
            .iter()
            .copied()
            .filter(|&i| known(i).is_none_or(|old| old < batch.stamp))
            .collect::<Vec<_>>();
        let lost = fields.len() - winners.len();
        if lost != 0 {
            if batch.local {
                return Err(Error::internal("local measurement clock regressed"));
            }
            self.skipped_fields = self.skipped_fields.saturating_add(lost as u64);
        }
        if winners.is_empty() {
            return Ok(winners);
        }
        // Nothing older than this can arrive after the current batch.
        let floor = batch.stamp.0.min(batch.other);
        let mut uniform = batch.stamp.0 > floor;
        let mut kept = Fields::default();
        for i in s.indices(Role::Field) {
            if s.columns[i].generated.is_some() {
                continue;
            }
            let won = winners.binary_search(&i).is_ok();
            let (stamp, null) = if won {
                (Some(batch.stamp), values[i] == Value::Null)
            } else {
                (known(i), row.is_none_or(|(_, r)| r[i] == Value::Null))
            };
            let stamp = stamp.filter(|v| v.0 > floor);
            // A missing value has no stamp, unlike an explicit NULL.
            uniform &= stamp == (!null).then_some(batch.stamp);
            kept.older |= stamp.is_none() && !null;
            kept.stamps.extend(stamp.map(|v| (i, v, null)));
        }
        let place = if let Some((place, old)) = mixed {
            self.expiry.remove(&(newest(&old)?, place.clone()));
            self.mixed.remove(&place);
            place
        } else {
            if let Some((version, _)) = row {
                self.release(version)?;
            }
            Arc::new(place)
        };
        if uniform {
            batch.uniform += 1;
        } else if !kept.stamps.is_empty() {
            self.expiry.insert((newest(&kept)?, place.clone()));
            self.mixed.insert(place, kept.into());
        }
        Ok(winners)
    }

    /// Call once after all points of the batch.
    pub(super) fn observed(&mut self, index: u64, batch: Incoming) {
        if batch.uniform != 0 {
            self.versions.insert(
                index,
                Version {
                    stamp: batch.stamp,
                    keys: batch.uniform,
                },
            );
        }
    }

    /// The remaining order is the same on both writers at a common cut. Local
    /// row versions differ, so compare just their stamps and use counts. A
    /// mixed point can become uniform when its older stamps expire.
    #[allow(clippy::type_complexity)]
    pub(super) fn order(
        &self,
        heads: &Cut,
    ) -> (BTreeMap<Stamp, u64>, Vec<(&Place, Vec<(usize, Stamp)>)>) {
        let floor = heads[0].clock.min(heads[1].clock);
        let mut uniform = BTreeMap::new();
        for v in self.versions.values() {
            *uniform.entry(v.stamp).or_default() += v.keys;
        }
        let mut mixed = vec![];
        for (place, fields) in &self.mixed {
            let (live, expired): (Vec<&(usize, Stamp, bool)>, Vec<_>) =
                fields.stamps.iter().partition(|f| f.1.0 > floor);
            let Some(first) = live.first().map(|f| f.1) else {
                continue;
            };
            if !fields.older
                && expired.iter().all(|f| f.2)
                && live.iter().all(|f| f.1 == first && !f.2)
            {
                *uniform.entry(first).or_default() += 1;
            } else {
                mixed.push((&**place, live.iter().map(|f| (f.0, f.1)).collect()));
            }
        }
        (uniform, mixed)
    }
    pub(super) fn mixed(&self) -> impl Iterator<Item = &Place> {
        self.mixed.keys().map(|p| &**p)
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
        while let Some(first) = self.expiry.get_min() {
            if first.0.0 > floor {
                break;
            }
            let first = first.clone();
            self.expiry.remove(&first);
            self.mixed.remove(&first.1);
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
        if self.expiry.len() != self.mixed.len() {
            return Err(Error::invalid("invalid active-active field history"));
        }
        let floor = heads[0].clock.min(heads[1].clock);
        for (place, fields) in &self.mixed {
            let max = newest(fields)?;
            if max.0 <= floor
                || !self.expiry.contains(&(max, place.clone()))
                || !fields.stamps.windows(2).all(|f| f[0].0 < f[1].0)
                || fields.stamps.iter().any(|(_, (clock, writer), _)| {
                    !(1..=2).contains(writer) || *clock > heads[(writer - 1) as usize].clock
                })
            {
                return Err(Error::invalid("invalid active-active field history"));
            }
        }
        Ok(())
    }
}
