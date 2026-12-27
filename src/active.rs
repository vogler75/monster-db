//! Two independently sequenced streams. Only the local Raft state machine
//! may advance a stream, its outbox, its SQL clock or a correction floor.
mod merge;
mod queue;
mod rows;
#[cfg(test)]
mod tests;

use crate::{
    config::Config,
    engine::{Applied, Change, Command, State},
    error::{Error, Result},
    replication::log::{decode, encode},
    storage::hex,
};
use bytes::Bytes;
use imbl::OrdMap;
pub use merge::{Cell, Field, Observations, Resolution, eligible, observations};
pub use queue::Snapshot;
pub(crate) use rows::{Clock, SqlHistory};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub struct Policy {
    pub writer: u64,
    pub owner: u64,
}
impl Policy {
    pub fn new(c: &Config) -> Option<Self> {
        c.active_active.as_ref().map(|a| Self {
            writer: c.node_id,
            owner: a.catalog_owner,
        })
    }
}

/// One rule for SQL, ingestion, WAL replay, backup restoration and the UI.
/// A measurement under review projects to NULL. Everything else is replaced by
/// the newest value or row, so those columns may have any nullability.
pub fn owner_only_reason(s: &crate::schema::Schema) -> Option<&'static str> {
    if s.series
        && !s.latest()
        && s.indices(crate::schema::Role::Field)
            .any(|i| !s.columns[i].nullable)
    {
        Some("Required fields cannot display a disputed value as NULL.")
    } else {
        None
    }
}
pub fn shared(s: &crate::schema::Schema) -> bool {
    owner_only_reason(s).is_none()
}
pub fn shared_measurement(s: &crate::schema::Schema) -> bool {
    s.series && shared(s)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub sequence: u64,
    pub digest: String,
    pub bytes: u64,
    #[serde(default)]
    pub(crate) clock: Clock,
}
pub type Cut = [Position; 2];
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchId {
    pub writer: u64,
    pub sequence: u64,
    pub digest: String,
    pub copies: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Frame {
    pub writer: u64,
    pub previous: Position,
    pub end: Position,
    pub issued: i64,
    pub payload: Bytes,
}
impl Frame {
    fn next(
        writer: u64,
        previous: &Position,
        issued: i64,
        payload: Bytes,
        clock: Clock,
    ) -> Result<Self> {
        if clock <= previous.clock || clock.physical < issued {
            return Err(Error::invalid("non-increasing active-active writer clock"));
        }
        let sequence = previous
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::limit("sequence exhausted"))?;
        let bytes = previous
            .bytes
            .checked_add(payload.len() as u64)
            .ok_or_else(|| Error::limit("byte position exhausted"))?;
        let mut hash = Sha256::new();
        hash.update(b"mdb-active-active-v3");
        hash.update(writer.to_be_bytes());
        hash.update(sequence.to_be_bytes());
        hash.update(issued.to_be_bytes());
        hash.update(clock.physical.to_be_bytes());
        hash.update(clock.logical.to_be_bytes());
        hash.update(bytes.to_be_bytes());
        hash.update(previous.digest.as_bytes());
        hash.update(&payload);
        Ok(Self {
            writer,
            previous: previous.clone(),
            issued,
            payload,
            end: Position {
                clock,
                sequence,
                bytes,
                digest: hex(&hash.finalize()),
            },
        })
    }
    pub fn verify(&self, writer: u64, previous: &Position) -> Result<()> {
        if self.writer != writer
            || &self.previous != previous
            || Self::next(
                writer,
                previous,
                self.issued,
                self.payload.clone(),
                self.end.clock,
            )?
            .end != self.end
        {
            return Err(Error::invalid(
                "active-active gap or divergent batch digest",
            ));
        }
        Ok(())
    }
    fn id(&self, local: bool) -> BatchId {
        BatchId {
            writer: self.writer,
            sequence: self.end.sequence,
            digest: self.end.digest.clone(),
            copies: if local { 1 } else { 2 },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Action {
    Publish {
        payload: Bytes,
        issued: i64,
        limit: u64,
    },
    Receive(Frame),
    Acknowledge(Position),
}
impl Action {
    pub fn command(self, db: &str) -> Command {
        Command::new(db, 0, vec![Change::Journal(Box::new(self))])
    }
    /// An empty frame advances only the origin's clock. An idle writer uses
    /// it to let both nodes retire SQL stamps that no message can precede.
    pub fn tick(db: &str, limit: u64) -> Result<Command> {
        Self::publish(Command::new(db, 0, vec![]), limit)
    }
    pub fn publish(cmd: Command, limit: u64) -> Result<Command> {
        let payload = Bytes::from(encode(&cmd).map_err(Error::internal)?);
        let mut outer = Self::Publish {
            payload,
            issued: cmd.issued,
            limit,
        }
        .command(&cmd.db);
        outer.issued = cmd.issued;
        outer.token = cmd.token;
        Ok(outer)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq, Ord, PartialOrd)]
pub struct RequestVersion {
    pub writer: u64,
    pub sequence: u64,
    pub fingerprint: String,
}

/// Keep both receipt references beyond their normal retry lifetime. Access
/// to the producer and request ID is restricted to cluster administrators.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Incident {
    pub producer: String,
    pub request_id: String,
    pub versions: Vec<RequestVersion>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Metadata {
    pub policy: Policy,
    pub seed: String,
    pub heads: Cut,
    pub ack: Position,
    pub fields: OrdMap<Cell, Arc<Field>>,
    pub conflicts: u64,
    pub incidents: OrdMap<String, Incident>,
    pub decisions: OrdMap<String, Arc<Resolution>>,
    pub touched: imbl::OrdSet<(String, String, i64)>,
    #[serde(default)]
    pub oldest: Option<i64>,
    #[serde(default)]
    pub(crate) sql: SqlHistory,
}

#[derive(Clone, Debug)]
pub struct Journal {
    pub meta: Metadata,
    queue: queue::Queue,
}
impl std::ops::Deref for Journal {
    type Target = Metadata;
    fn deref(&self) -> &Metadata {
        &self.meta
    }
}

impl Journal {
    pub fn new(policy: Policy, seed: String) -> Self {
        Self {
            meta: Metadata {
                policy,
                seed,
                heads: Default::default(),
                ack: Default::default(),
                fields: Default::default(),
                conflicts: 0,
                incidents: Default::default(),
                decisions: Default::default(),
                touched: Default::default(),
                oldest: None,
                sql: Default::default(),
            },
            queue: Default::default(),
        }
    }
    pub fn head(&self, writer: u64) -> &Position {
        &self.heads[(writer - 1) as usize]
    }
    pub fn local(&self) -> &Position {
        self.head(self.policy.writer)
    }
    pub fn queued(&self) -> u64 {
        self.local().bytes - self.ack.bytes
    }
    /// An imported receipt is already durable on its origin. For a local
    /// receipt only the recorded contiguous peer acknowledgement counts.
    pub fn delivered(&self, batch: &BatchId) -> bool {
        batch.writer != self.policy.writer || self.ack.sequence >= batch.sequence
    }
    pub fn validate_catalog(&self, state: &State) -> Result<()> {
        self.sql.validate(&self.heads, state.index)?;
        for cell in self.fields.keys() {
            let t = state.table(&cell.database, &cell.table)?;
            eligible(&t.schema)?;
            if t.schema.latest()
                || t.schema
                    .columns
                    .get(cell.column)
                    .is_none_or(|c| c.role != crate::schema::Role::Field)
                || !t.exists(&cell.key)
            {
                return Err(Error::invalid("orphaned active-active field metadata"));
            }
        }
        for (database, table, key) in self.sql.mixed() {
            let t = state.table(database, table)?;
            if !t.schema.latest() || !t.exists(key) {
                return Err(Error::invalid("orphaned active-active field history"));
            }
        }
        Ok(())
    }
    pub fn validate(&self, state: &State, cmd: &Command, origin: u64) -> Result<()> {
        let p = &self.policy;
        let accepts = |table: &str| {
            state
                .table(&cmd.db, table)
                .map(|t| shared_measurement(&t.schema))
        };
        if cmd.changes.is_empty() {
            return Err(Error::invalid("empty active-active command"));
        }
        let observing = matches!(cmd.changes.first(), Some(Change::Observe(_)));
        for change in &cmd.changes {
            match change {
                Change::Observe(obs) if observing && accepts(&obs.table)? => (),
                _ if observing => {
                    return Err(Error::unsupported(
                        "cannot mix active-active observations and ordinary writes",
                    ));
                }
                Change::Write { table, .. } if !state.table(&cmd.db, table)?.schema.series => (),
                _ if origin != p.owner => {
                    return Err(Error::new(
                        "25006",
                        format!("operation requires active-active catalog owner {}", p.owner),
                    ));
                }
                Change::CreateDatabase | Change::Schema { expected: None, .. }
                    if cmd.changes.len() == 1 => {}
                Change::CreateInflux(_)
                | Change::DropInflux { .. }
                | Change::CreateSqlView { .. }
                | Change::DropSqlView { .. }
                    if cmd.changes.len() == 1 => {}
                // A name and the new table it points to arrive together.
                Change::Schema { expected: None, .. } | Change::CreateInflux(_)
                    if matches!(
                        &cmd.changes[..],
                        [Change::Schema { .. }, Change::CreateInflux(_)]
                    ) => {}
                Change::Write { table, .. } if !accepts(table)? => (),
                Change::Resolve(r)
                    if cmd.changes.len() == 1
                        && r.cell.database == cmd.db
                        && accepts(&r.cell.table)?
                        && !state.table(&cmd.db, &r.cell.table)?.schema.latest() => {}
                Change::Configure { .. } | Change::Reject(_) if cmd.changes.len() == 1 => (),
                _ => {
                    return Err(Error::unsupported(
                        "active-active requires stable schemas and no bulk changes",
                    ));
                }
            }
        }
        Ok(())
    }
}

impl State {
    /// Same verified seed + same catalog and logical contents of all changed
    /// ranges. Bulk data cannot change in this mode, so never re-scan it.
    pub fn active_digest(&self) -> Result<String> {
        let j = self
            .dual
            .as_ref()
            .ok_or_else(|| Error::invalid("not active-active"))?;
        let mut hash = Sha256::new();
        hash.update(
            rmp_serde::to_vec(&(&j.seed, &j.heads, &j.fields, &j.decisions, &self.settings))
                .map_err(Error::internal)?,
        );
        hash.update(rmp_serde::to_vec(&j.sql.order(&j.heads)).map_err(Error::internal)?);
        for db in self.databases.values() {
            hash.update(
                rmp_serde::to_vec(&(&db.name, db.revision, &db.views, &db.influx, &db.sql_views))
                    .map_err(Error::internal)?,
            );
            for t in db.tables.values() {
                hash.update(rmp_serde::to_vec(&(&t.schema, t.rows)).map_err(Error::internal)?);
            }
        }
        for (database, table, day) in &j.touched {
            hash.update(rmp_serde::to_vec(&(database, table, day)).map_err(Error::internal)?);
            self.table(database, table)?
                .hash_active(*day, &mut hash, &j.sql)?;
        }
        Ok(hex(&hash.finalize()))
    }

    // The local WAL record contains the original patch. Replay reconstructs the
    // outbox and the logical mutation together, including after an API timeout.
    pub(crate) fn apply_journal(&mut self, action: &Action) -> Result<Applied> {
        let mut j = self
            .dual
            .take()
            .ok_or_else(|| Error::invalid("active-active mode required"))?;
        let writer = j.policy.writer;
        let mut done = Applied {
            index: self.index,
            ..Default::default()
        };
        let local = matches!(action, Action::Publish { .. });
        let frame = match action {
            Action::Acknowledge(end) => {
                if end.sequence >= j.ack.sequence {
                    j.acknowledge(end)?;
                }
                self.dual = Some(j);
                return Ok(done);
            }
            Action::Publish {
                payload,
                issued,
                limit,
            } => {
                if j.queued().saturating_add(payload.len() as u64) > *limit {
                    return Err(Error::new(
                        "53300",
                        "active-active delivery queue full, reconnect peer or increase capacity",
                    ));
                }
                let clock = Clock::tick(&j.heads, *issued)?;
                Frame::next(writer, j.local(), *issued, payload.clone(), clock)?
            }
            Action::Receive(f) => {
                let prior = j.head(3 - writer);
                if f.writer == 3 - writer && &f.end == prior && f.end.sequence != 0 {
                    f.verify(f.writer, &f.previous)?;
                    done.batch = Some(f.id(false));
                    self.dual = Some(j);
                    return Ok(done);
                }
                f.verify(3 - writer, prior)?;
                f.clone()
            }
        };
        let mut cmd: Command = decode(&frame.payload).map_err(|e| Error::invalid(e.to_string()))?;
        // Client commands never get here without changes, see validate().
        let tick = cmd.changes.is_empty();
        if !tick {
            j.validate(self, &cmd, frame.writer)?;
        }
        let size = cmd.check_size()?;
        // The origin already performed local snapshot checks. Its MVCC
        // indexes have no meaning here. Compare only portable row clocks.
        if !local
            || matches!(
                cmd.changes.first(),
                Some(Change::Observe(_) | Change::Resolve(_))
            )
        {
            cmd.base = self.index - 1;
            cmd.catalog = None;
        }
        let mut applied = if tick {
            done
        } else if matches!(cmd.changes.first(), Some(Change::Observe(_))) {
            let db = self
                .databases
                .get_mut(&cmd.db)
                .ok_or_else(Error::conflict)?;
            let other = j.head(3 - frame.writer).clock;
            let mut incoming = rows::Incoming::new(&frame, other, local);
            for change in &cmd.changes {
                let Change::Observe(obs) = change else {
                    return Err(Error::invalid("mixed observation batch"));
                };
                let table = db.tables.get_mut(&obs.table).ok_or_else(Error::conflict)?;
                done.affected += j.merge(&cmd.db, table, obs, &mut incoming, self.index)?;
            }
            j.meta.sql.observed(self.index, incoming);
            self.pending_bytes = self.pending_bytes.saturating_add(size as u64);
            done
        } else {
            let other = j.head(3 - frame.writer).clock;
            j.meta.sql.merge(self, &mut cmd, &frame, local, other)?;
            for change in &mut cmd.changes {
                if let Change::Resolve(r) = change {
                    *change = j.resolve(self.table(&cmd.db, &r.cell.table)?, r)?;
                }
                if let Change::Write { table, rows, .. } = change {
                    for day in rows
                        .iter()
                        .map(|m| m.key.partition)
                        .collect::<std::collections::BTreeSet<_>>()
                    {
                        j.meta.touched.insert((cmd.db.clone(), table.clone(), day));
                    }
                }
            }
            self.execute(&cmd)?
        };
        if let Some(db) = self.databases.get_mut(&cmd.db) {
            db.observation_fields = j.fields.clone();
        }
        applied.batch = Some(frame.id(local));
        if !local && let Some(t) = &cmd.token {
            if let Some(prior) = self.receipts.get(&t.key) {
                if prior.fingerprint != t.fingerprint
                    && let Ok(old) = &prior.outcome
                    && let Some(batch) = &old.batch
                {
                    let key = hex(&Sha256::digest(t.key.as_bytes()));
                    let (producer, request_id) = t
                        .key
                        .split_once(':')
                        .and_then(|(len, body)| body.split_at_checked(len.parse().ok()?))
                        .ok_or_else(|| Error::invalid("invalid producer identity"))?;
                    let versions = &mut j
                        .meta
                        .incidents
                        .entry(key)
                        .or_insert_with(|| Incident {
                            producer: producer.into(),
                            request_id: request_id.into(),
                            versions: vec![],
                        })
                        .versions;
                    versions.extend([
                        RequestVersion {
                            writer: batch.writer,
                            sequence: batch.sequence,
                            fingerprint: prior.fingerprint.clone(),
                        },
                        RequestVersion {
                            writer: frame.writer,
                            sequence: frame.end.sequence,
                            fingerprint: t.fingerprint.clone(),
                        },
                    ]);
                    versions.sort();
                    versions.dedup();
                }
            } else {
                self.receipts.record(t, self.index, Ok(applied.clone()));
            }
        }
        j.meta.heads[(frame.writer - 1) as usize] = frame.end.clone();
        j.meta.sql.retire(&j.meta.heads);
        if local {
            self.pending_bytes = self
                .pending_bytes
                .saturating_add(frame.payload.len() as u64);
            j.enqueue(frame);
        }
        self.dual = Some(j);
        Ok(applied)
    }
}
