//! Active/passive policy above a single Raft voter and one durable learner.
use super::{
    cluster::Replica,
    log::{Disk, decode, encode, err},
    membership::{self, Hello},
};
use crate::{
    auth::Identity,
    config::Config,
    engine::Command,
    error::{Error, Result},
    value,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value as J, json};
use std::{
    collections::BTreeSet,
    io,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

#[derive(Clone, Serialize, Deserialize, Default)]
struct Operation {
    id: String,
    body: String,
    phase: String,
    epoch: u64,
    active: u64,
}
impl Operation {
    fn view(&self) -> J {
        json!({"requestId":self.id,"phase":self.phase,"epoch":self.epoch.to_string(),"activeNodeId":self.active.to_string()})
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Record {
    epoch: u64,
    active: u64,
    timeout: u64,
    revision: u64,
    alone: bool,
    pending: Option<u64>,
    ops: Vec<Operation>,
}
impl Record {
    fn remember(&mut self, receipt: Operation) {
        if self.ops.len() >= 128 {
            self.ops.remove(0);
        }
        self.ops.push(receipt);
    }
}
/// One running process and the number of snapshots it has received. While it
/// stays the same, the state changes only by applying consecutive log entries.
type Instance = (uuid::Uuid, u64);
/// Two instances whose data matched at a log index in this epoch.
#[derive(Clone, Copy)]
struct Proof {
    instance: Instance,
    epoch: u64,
    index: u64,
}
#[derive(Serialize, Deserialize)]
struct Report {
    hello: Hello,
    instance: Instance,
    record: Record,
    durable: u64,
    applied: u64,
    verified: u64,
    voters: Vec<u64>,
    leader: Option<u64>,
}
struct Health {
    peer: Option<Report>,
    seen: Option<i64>,
    verified: u64,
    admitted: bool,
    proof: Option<Proof>,
    /// Highest log index known to be durable and applied on both nodes.
    confirmed: u64,
}
impl Health {
    fn see(&mut self, peer: &Report) {
        self.confirmed = self.confirmed.max(peer.durable.min(peer.applied));
    }
}
pub struct Pair {
    instance: uuid::Uuid,
    /// Never acknowledge a write that has only one copy.
    strict: bool,
    restart: AtomicBool,
    history: Vec<u64>,
    record: Mutex<Record>,
    health: Mutex<Health>,
    verifying: AtomicBool,
}
pub(super) fn initial_epoch(d: &Disk) -> io::Result<u64> {
    Ok(d.read::<Record>("pair")?.map_or(1, |r| r.epoch))
}
pub(super) fn recover(c: &Config, d: &Disk) -> io::Result<()> {
    if let Some(mut r) = d.read::<Record>("pair_promote")? {
        if let Some(op) = r.ops.last_mut() {
            op.phase = "SUCCEEDED".into()
        }
        d.take_over(c, &r)?;
    } else if let Some(r) = d.read::<Record>("pair_rejoin")? {
        let old = d
            .read::<Record>("pair")?
            .ok_or_else(|| err("missing pair record"))?;
        d.rejoin(old.epoch, &r)?;
    }
    Ok(())
}
impl Pair {
    pub fn single_copy(&self, id: u64) -> bool {
        if self.strict {
            return false;
        }
        let r = self.record.lock();
        if id == r.active {
            r.alone
        } else {
            self.health
                .lock()
                .peer
                .as_ref()
                .is_none_or(|s| s.record.alone)
        }
    }
    pub fn restarting(&self) -> bool {
        self.restart.load(Ordering::Acquire)
    }
    pub fn open(c: &Config, d: &Disk, bootstrap: bool) -> io::Result<Self> {
        let fresh = bootstrap || d.read::<bool>("pair_fresh")?.unwrap_or(false);
        let record = d.read::<Record>("pair")?.unwrap_or(Record {
            epoch: 1,
            active: 1,
            timeout: c.pair_timeout.unwrap_or(2000),
            revision: 1,
            alone: true,
            pending: None,
            ops: vec![],
        });
        d.write("pair", &record)?;
        if fresh {
            d.write("pair_fresh", &false)?;
        }
        Ok(Self {
            instance: uuid::Uuid::new_v4(),
            strict: c.pair_two_copies,
            restart: AtomicBool::new(false),
            history: d.read("pair_history")?.unwrap_or_default(),
            record: Mutex::new(record),
            health: Mutex::new(Health {
                peer: None,
                seen: None,
                verified: 0,
                admitted: fresh,
                proof: None,
                confirmed: 0,
            }),
            verifying: AtomicBool::new(false),
        })
    }
    fn modify(&self, d: &Disk, f: impl FnOnce(&mut Record)) -> Result<()> {
        let mut guard = self.record.lock();
        let mut next = guard.clone();
        f(&mut next);
        d.write("pair", &next).map_err(Error::internal)?;
        *guard = next;
        Ok(())
    }
    pub fn epoch(&self) -> u64 {
        self.record.lock().epoch
    }
}
const RPC: Duration = Duration::from_secs(2);
// The vote cannot move while the target is down. Return to the monitor so an
// operator can recover this node. The next contact resumes the transfer.
const TRANSFER: Duration = Duration::from_secs(5);
fn uncertain(index: u64) -> Error {
    Error::unavailable(format!(
        "locally committed at index {index}, second copy unconfirmed, check the result before retrying and reuse the request ID where supported"
    ))
}
fn readonly() -> Error {
    Error::new(
        "25006",
        "read-only pair member. Connect to the active node for writes",
    )
}
impl Replica {
    pub fn allow_write(&self) -> Result<()> {
        if let Some(p) = &self.pair {
            let r = p.record.lock();
            if p.restarting()
                || r.active != self.config.node_id
                || r.pending.is_some()
                || !p.health.lock().admitted
            {
                return Err(readonly());
            }
        }
        Ok(())
    }
    /// Refuse a strict write while a second copy is known to be unavailable.
    pub(super) fn require_copies(&self, command: &Command) -> Result<()> {
        let Some(p) = self.pair.as_ref().filter(|p| p.strict) else {
            return Ok(());
        };
        let ready = {
            let r = p.record.lock();
            let h = p.health.lock();
            !r.alone && h.verified > 0 && h.peer.is_some()
        };
        // A retry of a locally committed request must report that commit.
        if ready
            || command
                .token
                .as_ref()
                .is_some_and(|t| self.store.state.load().receipt(t, command.issued).is_some())
        {
            return Ok(());
        }
        Err(Error::new(
            "53300",
            "nothing was committed, two copies are required and the passive node is not in sync",
        ))
    }
    /// Whether an earlier commit can be reported as successful.
    pub fn copies_confirmed(&self, index: u64) -> bool {
        self.pair.as_ref().is_none_or(|p| {
            !p.strict
                || p.record.lock().active != self.config.node_id
                || p.health.lock().confirmed >= index
        })
    }
    pub(super) async fn confirm_copies(&self, index: u64) -> Result<()> {
        if self.copies_confirmed(index) {
            Ok(())
        } else {
            self.ack_pair(index).await
        }
    }
    fn pair_report(&self, p: &Pair) -> Report {
        let m = self.metrics();
        Report {
            hello: Hello::own(self),
            instance: (p.instance, self.store.installed.load(Ordering::Acquire)),
            record: p.record.lock().clone(),
            durable: self.store.disk.durable.load(Ordering::Acquire),
            applied: self.store.state.load().index,
            verified: p.health.lock().verified,
            voters: m.committed_membership_config.voter_ids().collect(),
            leader: m.current_leader,
        }
    }
    pub(super) fn pair_rpc(&self, body: &[u8]) -> io::Result<Vec<u8>> {
        let p = self
            .pair
            .as_ref()
            .ok_or_else(|| err("pair mode required"))?;
        let (hello, update): (Hello, Option<Record>) = decode(body)?;
        let id = 3 - self.config.node_id;
        if hello
            != (Hello {
                node_id: id,
                peer: self.config.member(id).map_err(err)?,
                ..Hello::own(self)
            })
        {
            return Err(err("incompatible pair configuration"));
        }
        if let Some(next) = update {
            let mut r = p.record.lock();
            if r.active != id
                || next.active != id
                || next.epoch != r.epoch
                || next.revision < r.revision
                || r.pending.is_some() && next.pending != r.pending
            {
                return Err(err("stale pair update"));
            }
            self.store.disk.write("pair", &next)?;
            #[cfg(feature = "test-controls")]
            if next.pending.is_some() {
                crate::faults::crash(crate::faults::PAIR_FENCE);
            }
            *r = next;
        }
        encode(&self.pair_report(p))
    }
    async fn contact(&self, update: Option<Record>) -> Result<Report> {
        let id = 3 - self.config.node_id;
        let peer = self.config.member(id)?;
        let s: Report = self
            .net
            .post(id, &peer, "pair", &(Hello::own(self), update), RPC)
            .await
            .map_err(|_| Error::unavailable("pair peer unavailable"))?;
        if s.hello
            != (Hello {
                node_id: id,
                peer,
                ..Hello::own(self)
            })
        {
            return Err(Error::invalid("pair peer identity mismatch"));
        }
        Ok(s)
    }
    pub(super) async fn ack_pair(&self, index: u64) -> Result<()> {
        let p = self.pair.as_ref().unwrap();
        let (alone, wait, epoch) = {
            let r = p.record.lock();
            (r.alone, r.timeout, r.epoch)
        };
        if alone {
            return if p.strict {
                Err(uncertain(index))
            } else {
                Ok(())
            };
        }
        let confirmed = timeout(Duration::from_millis(wait), async {
            loop {
                if let Ok(peer) = self.contact(None).await
                    && peer.record.epoch == epoch
                    && peer.record.active == self.config.node_id
                    && peer.durable >= index
                    && peer.applied >= index
                {
                    p.health.lock().see(&peer);
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if confirmed.is_err() {
            p.modify(&self.store.disk, |r| r.alone = true)?;
            let mut h = p.health.lock();
            h.verified = 0;
            h.peer = None;
            if p.strict {
                return Err(uncertain(index));
            }
        }
        self.allow_write()
    }
    pub(crate) fn view_pair(&self, p: &Pair) -> J {
        let s = self.status();
        let r = p.record.lock();
        let h = p.health.lock();
        let peer = h.peer.as_ref();
        let local = self.config.node_id;
        let active = r.active == local;
        let writable = !p.restarting()
            && self.store.disk.fault.get().is_none()
            && active
            && h.admitted
            && r.pending.is_none()
            && s.leader_id == Some(local)
            && !s.isolated
            && s.voters == [local]
            && (!p.strict || !r.alone && h.verified > 0 && peer.is_some());
        let (alone, verified) = if active {
            (r.alone, h.verified)
        } else {
            peer.map_or((true, 0), |s| (s.record.alone, s.verified))
        };
        let state = if r.pending.is_some() {
            "SWITCHING"
        } else if active && !h.admitted {
            "WAITING_FOR_CONFIRMATION"
        } else if peer.is_none() {
            "ALONE"
        } else if alone || verified == 0 {
            "CATCHING_UP"
        } else {
            "IN_SYNC"
        };
        json!({
            "pairId": self.config.cluster_id,
            "epoch": r.epoch.to_string(),
            "localNodeId": local.to_string(),
            "activeNodeId": r.active.to_string(),
            "role": if active { "ACTIVE" } else { "PASSIVE" },
            "writable": writable,
            "requireTwoCopies": p.strict,
            "state": state,
            "lastContact": h.seen.map(value::timestamp),
            "lagEntries": peer.map(|s| s.applied.abs_diff(self.store.state.load().index).to_string()),
            "localDurableIndex": s.durable_index.to_string(),
            "localAppliedIndex": s.applied_index.to_string(),
            "peerDurableIndex": peer.map(|s| s.durable.to_string()),
            "peerAppliedIndex": peer.map(|s| s.applied.to_string()),
            "snapshotBytes": s.snapshot_bytes.to_string(),
            "snapshotTotal": s.snapshot_total.to_string(),
            "lastVerifiedIndex": (verified > 0).then(|| verified.to_string()),
            "preservedEpochs": p.history.iter().map(u64::to_string).collect::<Vec<_>>(),
            "settings": { "revision": r.revision.to_string(), "ackTimeoutMs": r.timeout },
            "currentOperation": r.ops.last().map(Operation::view)
        })
    }
    pub async fn redundancy(&self, op: &str, id: &Identity, args: &J) -> Result<J> {
        let Some(p) = &self.pair else {
            return if op.starts_with("redundancy") {
                Ok(J::Null)
            } else {
                Err(Error::unsupported("pair mode required"))
            };
        };
        if matches!(op, "redundancy" | "redundancyChanged") {
            return Ok(self.view_pair(p));
        }
        if !id.cluster_admin() {
            return Err(Error::forbidden());
        }
        if op == "redundancyOperation" {
            return Ok(p
                .record
                .lock()
                .ops
                .iter()
                .find(|x| x.id == args["requestId"])
                .map_or(J::Null, Operation::view));
        }
        let _change = self.membership.try_lock().map_err(|_| Error::conflict())?;
        let input = &args["input"];
        let req = input["requestId"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 128)
            .ok_or_else(|| Error::invalid("invalid request ID"))?;
        let body = crate::auth::token_hash(format!("{}:{}:{}", id.id, op, input).as_bytes());
        let mut r = p.record.lock().clone();
        if let Some(old) = r.ops.iter().find(|x| x.id == req) {
            return if old.body == body {
                Ok(old.view())
            } else {
                Err(Error::conflict())
            };
        }
        if input["pairId"] != self.config.cluster_id
            || input["expectedEpoch"]
                .as_str()
                .and_then(|v| v.parse::<u64>().ok())
                != Some(r.epoch)
            || r.pending.is_some() && op != "promotePassive"
        {
            return Err(Error::conflict());
        }
        let local = self.config.node_id;
        let target = 3 - local;
        let mut receipt = Operation {
            id: req.into(),
            body,
            phase: "SUCCEEDED".into(),
            epoch: r.epoch,
            active: r.active,
        };
        tracing::info!(actor=%id.id,op,local,target,epoch=r.epoch,request_id=req,"pair operation");
        if op == "promotePassive" {
            // An interrupted switch leaves both nodes fenced. If the peer is
            // gone for good, either survivor can take over from that state.
            let interrupted = r.pending;
            if r.active == local && interrupted.is_none()
                || input["fencedNodeId"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    != Some(target)
                || input["confirmFenced"] != true
                || input["acceptPossibleDataLoss"] != true
                || self.store.state.load().index == 0
                || self.store.disk.fault.get().is_some()
                || self.contact(None).await.is_ok()
                || p.restarting()
            {
                return Err(Error::conflict());
            }
            let _gate = self.proposals.write().await;
            {
                let current = p.record.lock();
                if current.epoch != r.epoch || current.pending != interrupted {
                    return Err(Error::conflict());
                }
            }
            // The lost peer may already have completed the switch in the next
            // epoch. Skip that epoch so its history can never tie with ours.
            r.epoch += if interrupted.is_some() { 2 } else { 1 };
            if interrupted.is_some()
                && let Some(op) = r.ops.last_mut()
            {
                op.phase = "FAILED".into();
            }
            r.pending = None;
            r.active = local;
            r.alone = true;
            receipt.phase = "TRANSFERRING".into();
            receipt.active = local;
            receipt.epoch = r.epoch;
            r.remember(receipt.clone());
            self.store
                .disk
                .write("pair_promote", &r)
                .map_err(Error::internal)?;
            #[cfg(feature = "test-controls")]
            crate::faults::crash(crate::faults::PAIR_PROMOTE);
            p.restart.store(true, Ordering::Release);
            return Ok(receipt.view());
        }
        if op == "confirmActive" {
            if r.active != local
                || input["fencedNodeId"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    != Some(target)
                || input["confirmFenced"] != true
                || p.health.lock().admitted
                || self.contact(None).await.is_ok()
            {
                return Err(Error::conflict());
            }
            p.modify(&self.store.disk, |r| {
                r.alone = true;
                r.remember(receipt.clone())
            })?;
            p.health.lock().admitted = true;
            return Ok(receipt.view());
        }
        self.allow_write()?;
        if self.view_pair(p)["state"] != "IN_SYNC" {
            return Err(Error::unavailable("both nodes must be in sync"));
        }
        let _gate = self.proposals.write().await;
        self.barrier().await?;
        if self.view_pair(p)["state"] != "IN_SYNC" || r.epoch != p.epoch() {
            return Err(Error::conflict());
        }
        let remote = self.contact(None).await?;
        if remote.applied != self.store.state.load().index
            || remote.durable < remote.applied
            || remote.record.epoch != r.epoch
            || remote.record.active != local
        {
            return Err(Error::conflict());
        }
        match op {
            "updateRedundancySettings" => {
                if input["expectedRevision"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    != Some(r.revision)
                {
                    return Err(Error::conflict());
                }
                r.timeout = input["ackTimeoutMs"]
                    .as_u64()
                    .filter(|t| (100..=60000).contains(t))
                    .ok_or_else(|| Error::invalid("ackTimeoutMs must be between 100 and 60000"))?;
                r.revision += 1;
            }
            "switchActive" => {
                if input["expectedActiveNodeId"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    != Some(local)
                    || input["targetNodeId"]
                        .as_str()
                        .and_then(|v| v.parse::<u64>().ok())
                        != Some(target)
                {
                    return Err(Error::conflict());
                }
                // The proposal gate is held until the pending fence is durable.
                membership::compare_locked(self, target, &self.config.member(target)?).await?;
                r.pending = Some(target);
                receipt.phase = "TRANSFERRING".into();
            }
            _ => return Err(Error::unsupported("operation unavailable")),
        }
        r.remember(receipt.clone());
        p.modify(&self.store.disk, |s| *s = r.clone())?;
        #[cfg(feature = "test-controls")]
        if r.pending.is_some() {
            crate::faults::crash(crate::faults::PAIR_INTENT);
        }
        // The monitor owns membership transitions so dropping a client
        // connection cannot cancel a switch after the durable write fence.
        if op != "switchActive" {
            self.contact(Some(r)).await?;
        }
        Ok(receipt.view())
    }
}

/// Return to two copies. After a short disconnect the log alone proves that
/// two unchanged processes still hold the same data. Compare otherwise.
async fn resync(n: &Replica, p: &Pair, other: u64) -> Result<()> {
    let epoch = p.epoch();
    let (instance, proof) = {
        let h = p.health.lock();
        let Some(peer) = &h.peer else { return Ok(()) };
        (peer.instance, h.proof)
    };
    let known = proof.filter(|proof| proof.instance == instance && proof.epoch == epoch);
    let index = match known {
        Some(proof) => proof.index,
        None => {
            let (index, _) = membership::compare(n, other, &n.config.member(other)?, true).await?;
            p.health.lock().proof = Some(Proof {
                instance,
                epoch,
                index,
            });
            index
        }
    };
    let _gate = n.proposals.write().await;
    // Writes are paused. A busy passive needs a moment for the last entries.
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline {
        let s = n.contact(None).await?;
        if s.instance != instance || s.record.epoch != epoch || p.epoch() != epoch {
            return Ok(());
        }
        let latest = n.store.state.load().index;
        if s.applied >= latest && s.durable >= latest {
            n.allow_write()?;
            p.modify(&n.store.disk, |r| r.alone = false)?;
            let mut h = p.health.lock();
            h.verified = index;
            h.see(&s);
            h.peer = Some(s);
            tracing::info!(index, latest, compared = known.is_none(), "pair is in sync");
            return Ok(());
        }
        sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

pub async fn monitor(n: Replica) -> io::Result<()> {
    let p = n.pair.as_ref().unwrap();
    let id = n.config.node_id;
    let other = 3 - id;
    loop {
        sleep(Duration::from_millis(250)).await;
        if p.restarting() {
            sleep(Duration::from_millis(400)).await;
            return Ok(());
        }
        let started = std::time::Instant::now();
        let contact = n.contact(None).await;
        // The passive has no outbound append stream. Use its existing probe.
        if p.record.lock().active != id {
            let peer = n.config.member(other).map_err(err)?;
            n.net.observe_peer(
                other,
                &peer,
                started,
                contact.as_ref().err().map(|e| e as &dyn std::fmt::Display),
            );
        }
        let Ok(remote) = contact else {
            let mut h = p.health.lock();
            h.peer = None;
            h.verified = 0;
            continue;
        };
        let mut r = p.record.lock().clone();
        let m = n.metrics();
        let voters = m
            .committed_membership_config
            .voter_ids()
            .collect::<Vec<_>>();
        // Resume after a crash at either durable intent, or during joint
        // consensus. Only the original active can initiate this transfer.
        if r.active == id
            && r.epoch == remote.record.epoch
            && remote.record.active == id
            && m.current_leader == Some(id)
            && (r.pending == Some(other)
                || r.revision > remote.record.revision
                || r.timeout != remote.record.timeout)
            && let Ok(_lock) = n.membership.try_lock()
        {
            if (remote.record.pending != r.pending
                || remote.record.revision != r.revision
                || remote.record.timeout != r.timeout)
                && n.contact(Some(r.clone())).await.is_err()
            {
                continue;
            }
            if r.pending == Some(other) && voters != [other] {
                match timeout(
                    TRANSFER,
                    n.raft.change_membership(BTreeSet::from([other]), true),
                )
                .await
                {
                    Ok(Ok(_)) => (),
                    Ok(Err(e)) => tracing::warn!("resuming pair switch: {e}"),
                    Err(_) => tracing::warn!("pair switch is waiting for the peer"),
                }
            }
        }
        // The peer took over instead of completing our pending switch. Only a
        // matching receipt in the next epoch proves that the switch finished.
        let completed = remote.record.epoch == r.epoch + 1
            && r.pending == Some(remote.record.active)
            && r.ops.last().is_some_and(|op| {
                remote
                    .record
                    .ops
                    .iter()
                    .any(|o| o.body == op.body && o.phase == "SUCCEEDED")
            });
        if remote.record.epoch > r.epoch
            && remote.record.active == other
            && (r.pending.is_none() || !completed)
        {
            let _gate = n.proposals.write().await;
            p.health.lock().admitted = false;
            n.store.disk.write("pair_rejoin", &remote.record)?;
            p.restart.store(true, Ordering::Release);
            return Ok(());
        }
        // A removed leader can keep heartbeating after the last membership
        // change. The new sole voter may campaign only after both sides have
        // committed that exact configuration and installed the write fence.
        if r.pending == Some(id)
            && remote.record.pending == Some(id)
            && voters == [id]
            && remote.voters == [id]
            && m.current_leader != Some(id)
        {
            n.raft.trigger().elect(false).await.map_err(err)?;
            continue;
        }
        if let Some(target) = r.pending
            && voters == [target]
            && remote.voters == [target]
            // After a crash the local leader hint can be empty, and the
            // advanced peer cannot heartbeat across the epoch boundary.
            && ((m.current_leader == Some(target) && remote.leader == Some(target))
                || completed)
        {
            p.modify(&n.store.disk, |r| {
                r.active = target;
                r.pending = None;
                r.epoch += 1;
                // Both copies were checked before the switch. Keep waiting
                // for the second durable copy as soon as writes resume.
                r.alone = false;
                if let Some(op) = r.ops.last_mut() {
                    op.phase = "SUCCEEDED".into();
                    op.epoch = r.epoch;
                    op.active = target
                }
            })
            .map_err(err)?;
            r = p.record.lock().clone();
            #[cfg(feature = "test-controls")]
            crate::faults::crash(crate::faults::PAIR_SETTLED);
            tracing::info!(
                epoch = r.epoch,
                active = target,
                index = n.store.state.load().index,
                "pair transfer completed"
            );
            n.net.pair_epoch.store(r.epoch, Ordering::Release);
            let mut h = p.health.lock();
            h.verified = 0;
            h.admitted = true;
        }
        let agrees = r.epoch == remote.record.epoch && r.active == remote.record.active;
        {
            let mut h = p.health.lock();
            if agrees && r.pending.is_none() && remote.record.pending.is_none() {
                h.admitted = true;
            }
            if !agrees && r.epoch <= remote.record.epoch {
                h.admitted = false;
                h.verified = 0
            }
            h.seen = Some(value::now());
            if agrees && r.active == id {
                h.see(&remote);
            }
            h.peer = Some(remote);
        }
        if !agrees
            || r.pending.is_some()
            || r.active != id
            || voters != [id]
            || m.current_leader != Some(id)
        {
            continue;
        }
        if m.membership_config.get_node(&other).is_none() {
            let Ok(_lock) = n.membership.try_lock() else {
                continue;
            };
            if let Err(e) = n
                .raft
                .add_learner(other, n.config.member(other).map_err(err)?, false)
                .await
            {
                tracing::warn!("pair learner: {e}")
            }
            continue;
        }
        let close_enough = n
            .store
            .state
            .load()
            .index
            .saturating_sub(p.health.lock().peer.as_ref().map_or(0, |s| s.applied))
            <= 32;
        if close_enough
            && p.health.lock().verified == 0
            && !p.verifying.swap(true, Ordering::AcqRel)
        {
            let node = n.clone();
            tokio::spawn(async move {
                let p = node.pair.as_ref().unwrap();
                if let Err(e) = resync(&node, p, other).await {
                    tracing::warn!("pair verification failed: {e}");
                }
                p.verifying.store(false, Ordering::Release);
            });
        }
    }
}
