//! Outbox publication and query data share the same atomic checkpoint.
//! The live tail is bounded by the uncheckpointed WAL budget. Older frames
//! reside in immutable Zstd Parquet packs excluded from database scans.
use super::{Frame, Journal, Metadata, Position};
use crate::{
    error::{Error, Result},
    replication::log::{decode, encode},
    schema::{Column, Role, Schema},
    storage::{Block, DiskRow, Options, Segment},
    value::{Kind, Value},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use imbl::OrdMap;
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Arc};

const PACK_BYTES: usize = 4 << 20;
const PACK_ROWS: usize = 256;

#[derive(Clone, Debug, Default)]
pub(super) struct Queue {
    pending: OrdMap<u64, Arc<Frame>>,
    packs: OrdMap<u64, Arc<Block>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Snapshot {
    meta: Metadata,
    packs: Vec<(u64, Segment)>,
}
fn schema() -> Schema {
    Schema {
        id: "active-outbox-v1".into(),
        name: "active_outbox".into(),
        series: false,
        revision: 1,
        conflicts: None,
        primary: vec![0],
        columns: vec![Column::new("batch", Kind::Text, Role::Attribute)],
    }
}
impl Snapshot {
    /// Only a mutually verified cut can become a new active-active seed, or
    /// the complete local state of a survivor whose peer was declared lost.
    /// Its undelivered frames are already part of the exported tables.
    /// Keep disputed values and correction floors, never the source writer's
    /// delivery obligations, sequence space or retry receipts.
    pub(crate) fn for_export(&mut self, verified: Option<&super::Cut>) -> Result<()> {
        if let Some(verified) = verified
            && (self.meta.heads != *verified
                || !self.packs.is_empty()
                || self.meta.heads[(self.meta.policy.writer - 1) as usize] != self.meta.ack)
        {
            return Err(Error::unavailable(
                "active-active backup requires a fully delivered verified cut",
            ));
        }
        self.packs.clear();
        self.meta.heads = Default::default();
        // This is a new writer pair. No frames from the old pair can arrive.
        self.meta.sql = Default::default();
        self.meta.ack = Default::default();
        self.meta.oldest = None;
        self.meta.touched.clear();
        Ok(())
    }

    pub(crate) fn seed(self, policy: super::Policy, seed: String) -> Result<Journal> {
        if !self.packs.is_empty()
            || self.meta.ack.sequence != 0
            || self.meta.heads.iter().any(|h| h.sequence != 0)
        {
            return Err(Error::invalid(
                "cannot restore an undelivered active-active journal",
            ));
        }
        Ok(Journal {
            meta: Metadata {
                policy,
                seed,
                ..self.meta
            },
            queue: Queue::default(),
        })
    }

    /// Tables with explicit NULLs, disputes or decisions, by database.
    pub(crate) fn reviewed(&self) -> std::collections::BTreeSet<(String, String)> {
        self.meta
            .fields
            .keys()
            .map(|c| (c.database.clone(), c.table.clone()))
            .collect()
    }

    pub(crate) fn resolved(&self) -> bool {
        self.meta.conflicts == 0
            && self.meta.fields.values().all(|f| !f.disputed())
            && self.packs.is_empty()
            && self.meta.heads.iter().all(|p| p.sequence == 0)
    }

    pub fn files(&self) -> impl Iterator<Item = &Segment> {
        self.packs.iter().map(|(_, b)| b)
    }
    pub fn load(&self, dir: &Path) -> Result<Journal> {
        let p = &self.meta.policy;
        if !(1..=2).contains(&p.writer) || !(1..=2).contains(&p.owner) {
            return Err(Error::invalid("invalid active-active checkpoint identity"));
        }
        let mut j = Journal {
            meta: self.meta.clone(),
            queue: Queue::default(),
        };
        let mut next = j.ack.sequence + 1;
        for (start, segment) in &self.packs {
            let end = start
                .checked_add(segment.rows as u64)
                .ok_or_else(|| Error::invalid("outbox pack overflow"))?;
            if segment.rows == 0
                || segment.rows > PACK_ROWS
                || segment.columns != 1
                || *start > next
                || end <= next
                || (*start < next && !j.queue.packs.is_empty())
            {
                return Err(Error::invalid(
                    "gap or overlap in active-active delivery queue",
                ));
            }
            j.queue
                .packs
                .insert(*start, Block::open(dir, segment.clone())?);
            next = end;
        }
        if next != j.local().sequence + 1
            || j.ack.bytes > j.local().bytes
            || j.local().sequence == j.ack.sequence && j.local() != &j.ack
            || j.disputed().count() as u64 != j.conflicts
        {
            return Err(Error::invalid(
                "inconsistent active-active journal metadata",
            ));
        }
        Ok(j)
    }
}

impl Journal {
    pub fn files(&self) -> impl Iterator<Item = &Arc<Block>> {
        self.queue.packs.values()
    }
    pub(super) fn enqueue(&mut self, frame: Frame) {
        self.meta.oldest.get_or_insert(frame.issued);
        self.queue.pending.insert(frame.end.sequence, frame.into());
    }
    fn prune(&mut self) {
        let ack = self.ack.sequence;
        while let Some((start, b)) = self.queue.packs.iter().next() {
            let start = *start;
            if start + b.meta.rows as u64 > ack + 1 {
                break;
            }
            self.queue.packs.remove(&start);
        }
        while let Some((&seq, _)) = self.queue.pending.iter().next() {
            if seq > ack {
                break;
            }
            self.queue.pending.remove(&seq);
        }
    }
    /// Read one bounded delivery window. Reconnect starts at the partner's
    /// confirmed offset, including in the middle of a previously sent pack.
    pub fn window(&self, first: u64) -> Result<Vec<Frame>> {
        if first <= self.ack.sequence || first > self.local().sequence + 1 {
            return Err(Error::invalid(
                "requested sequence outside retained active-active queue",
            ));
        }
        if first > self.local().sequence {
            return Ok(vec![]);
        }
        if let Some((&start, block)) = self.queue.packs.range(..=first).next_back() {
            let offset = (first - start) as usize;
            if offset < block.meta.rows {
                let ids = (offset..block.meta.rows).collect::<Vec<_>>();
                return block
                    .read(&schema(), &ids, &[0])?
                    .into_iter()
                    .map(|row| {
                        let [Value::Text(payload)] = row.as_slice() else {
                            return Err(Error::internal("damaged delivery pack row"));
                        };
                        let bytes = STANDARD.decode(payload).map_err(Error::internal)?;
                        decode(&bytes).map_err(Error::internal)
                    })
                    .collect();
            }
        }
        let mut frames = vec![];
        let mut bytes = 0;
        for (_, frame) in self.queue.pending.range(first..).take(PACK_ROWS) {
            bytes += frame.payload.len();
            frames.push(frame.as_ref().clone());
            if bytes >= PACK_BYTES {
                break;
            }
        }
        if frames.first().map(|f| f.end.sequence) != Some(first) {
            return Err(Error::internal("active-active delivery queue gap"));
        }
        Ok(frames)
    }
    pub fn confirm(&self, pos: &Position) -> Result<()> {
        let expected = if pos == self.local() || pos == &self.ack {
            return Ok(());
        } else if pos.sequence <= self.ack.sequence || pos.sequence > self.local().sequence {
            return Err(Error::invalid(
                "peer lost acknowledged history or has an unknown origin",
            ));
        } else if let Some(f) = self.queue.pending.get(&pos.sequence) {
            f.end.clone()
        } else {
            self.window(pos.sequence)?
                .first()
                .ok_or_else(|| Error::internal("missing acknowledged frame"))?
                .end
                .clone()
        };
        if &expected != pos {
            return Err(Error::invalid("conflicting active-active sequence digest"));
        }
        Ok(())
    }
    pub(super) fn acknowledge(&mut self, pos: &Position) -> Result<()> {
        self.confirm(pos)?;
        self.meta.ack = pos.clone();
        self.prune();
        self.meta.oldest = if self.queued() == 0 {
            None
        } else if let Some(frame) = self.queue.pending.get(&(pos.sequence + 1)) {
            Some(frame.issued)
        } else {
            self.window(pos.sequence + 1)?.first().map(|f| f.issued)
        };
        Ok(())
    }
    pub fn checkpoint(&mut self, dir: &Path) -> Result<Snapshot> {
        while let Some((&first, _)) = self.queue.pending.iter().next() {
            let frames = self.window(first)?;
            let items = frames
                .iter()
                .map(|f| {
                    let data = encode(f).map_err(Error::internal)?;
                    Ok((
                        f.end.sequence.to_be_bytes(),
                        [Value::Text(STANDARD.encode(data))],
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            let rows = items
                .iter()
                .map(|(key, row)| DiskRow {
                    key,
                    version: u64::from_be_bytes(*key),
                    row: Some(row),
                })
                .collect::<Vec<_>>();
            let block = Block::write(dir, &schema(), &rows, &Options::default())?;
            self.queue.packs.insert(first, block);
            for f in frames {
                self.queue.pending.remove(&f.end.sequence);
            }
        }
        Ok(Snapshot {
            meta: self.meta.clone(),
            packs: self
                .queue
                .packs
                .iter()
                .map(|(start, b)| (*start, b.meta.clone()))
                .collect(),
        })
    }
    pub fn adopt(&mut self, persisted: &Self) {
        // The snapshot may have raced both new writes and acknowledgements.
        // Never install its older positions or resurrect a delivered pack.
        self.queue.packs = persisted.queue.packs.clone();
        while let Some((&first, _)) = self.queue.pending.iter().next() {
            if first > persisted.local().sequence {
                break;
            }
            self.queue.pending.remove(&first);
        }
        self.prune();
    }
}
