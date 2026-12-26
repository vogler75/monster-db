//! Bidirectional delivery between two independent local WALs. A successful
//! peer response is sent only after the receiving state machine has applied
//! its durable WAL entry. Never use a Raft match index to trim this outbox.
use super::{
    cluster::Replica,
    log::{Disk, decode, encode, err},
};
use crate::{
    active::{Action, Cell, Cut, Frame, Journal, Position},
    engine::{Applied, Change, Command, State},
    error::{Error, Result},
    value::{self, timestamp},
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Notify, time::sleep};
use uuid::Uuid;

const HEARTBEAT: Duration = Duration::from_millis(300);
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(8);
// Only the catalog owner initiates comparisons. Let both proofs complete
// before scheduling another cut and bound the time spent on admission.
const PIN_INTERVAL: Duration = Duration::from_secs(1);
const PIN_TIMEOUT: Duration = Duration::from_millis(450);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Identity {
    writer: Uuid,
    bound: Option<Uuid>,
    enrolled: bool,
    paused: bool,
    #[serde(default)]
    fence: Option<Fence>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Fence {
    nonce: Uuid,
    cell: Cell,
}
impl Identity {
    pub(super) fn fresh() -> Self {
        Self {
            writer: Uuid::new_v4(),
            bound: None,
            enrolled: false,
            paused: false,
            fence: None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Proof {
    cut: Cut,
    digest: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Hello {
    node: u64,
    writer: Uuid,
    bound: Option<Uuid>,
    seed: String,
    heads: Cut,
    ack: Position,
    proof: Option<Proof>,
    hashing: bool,
    pinned: bool,
    fenced: Option<Uuid>,
    release: Option<Uuid>,
}
#[derive(Serialize, Deserialize)]
struct Offer {
    hello: Hello,
    frames: Vec<Frame>,
    reserve: Option<Fence>,
    pin: bool,
}
#[derive(Default)]
struct Health {
    connected: bool,
    last_contact: Option<i64>,
    last_error: Option<String>,
    observed: Option<Cut>,
    proof: Option<Proof>,
    hashing: bool,
    pin_timer: Option<Instant>,
    verified: Option<Proof>,
    alarm: Option<String>,
    free: Option<u64>,
    last_copies: Option<u8>,
    sent: u64,
    received: u64,
    last_rate: Option<(Instant, u64, u64, u64)>,
    rate: f64,
    apply_rate: f64,
    drain: f64,
}

pub struct Coordinator {
    identity: Mutex<Identity>,
    health: Mutex<Health>,
    receiving: tokio::sync::Mutex<()>,
    wake: Notify,
    delivered: Notify,
    /// Permanent once an operator has written off the other writer.
    lost: AtomicBool,
}
impl Coordinator {
    pub(crate) fn peer_lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }
    /// A survivor exports its own applied state. Otherwise both writers must
    /// have agreed on the exported cut.
    pub(crate) fn export_cut(&self) -> Result<Option<Cut>> {
        if self.peer_lost() {
            Ok(None)
        } else {
            self.verified_cut().map(Some)
        }
    }
    pub(crate) fn verified_cut(&self) -> Result<Cut> {
        let id = self.identity.lock().clone();
        let h = self.health.lock();
        h.verified
            .as_ref()
            .filter(|_| {
                h.connected
                    && !id.paused
                    && h.alarm.is_none()
                    && id.fence.is_none()
                    && !self.peer_lost()
            })
            .map(|p| p.cut.clone())
            .ok_or_else(|| {
                Error::unavailable("active-active backup requires connected, verified writers")
            })
    }

    pub(super) fn open(disk: &Disk) -> io::Result<Self> {
        let identity: Identity = disk
            .read("active_identity")?
            .ok_or_else(|| err("missing active-active writer identity"))?;
        if identity.enrolled && identity.bound.is_none() || identity.bound == Some(identity.writer)
        {
            return Err(err("invalid active-active enrollment"));
        }
        let free = crate::management::metrics::free_bytes(&disk.dir);
        Ok(Self {
            identity: Mutex::new(identity),
            health: Mutex::new(Health {
                free,
                ..Default::default()
            }),
            receiving: Default::default(),
            wake: Notify::new(),
            delivered: Notify::new(),
            lost: AtomicBool::new(disk.read("active_peer_lost")?.unwrap_or(false)),
        })
    }
    fn hello(&self, j: &Journal) -> Hello {
        let id = self.identity.lock().clone();
        let h = self.health.lock();
        Hello {
            node: j.policy.writer,
            writer: id.writer,
            bound: id.bound,
            seed: j.seed.clone(),
            heads: j.heads.clone(),
            ack: j.ack.clone(),
            proof: h.proof.clone(),
            hashing: h.hashing,
            pinned: false,
            fenced: id.fence.map(|f| f.nonce),
            release: None,
        }
    }
    fn bind(&self, n: &Replica, peer: &Hello, j: &Journal) -> Result<()> {
        let mut id = self.identity.lock();
        if self.peer_lost() {
            return Err(Error::unavailable(
                "this writer was declared lost, restore both writers from a survivor backup",
            ));
        }
        if id.paused {
            return Err(Error::unavailable("replication is paused"));
        }
        if peer.node != 3 - j.policy.writer
            || peer.writer == id.writer
            || peer.bound.is_some_and(|p| p != id.writer)
            || id.bound.is_some_and(|p| p != peer.writer)
            || peer.seed != j.seed
        {
            return Err(Error::invalid(
                "active-active seed or writer identity mismatch, retaining both histories",
            ));
        }
        if id.bound.is_none() || !id.enrolled && peer.bound == Some(id.writer) {
            if id.bound.is_none() && j.heads.iter().any(|p| p.sequence != 0) {
                return Err(Error::invalid("refusing to re-enroll used writer storage"));
            }
            let mut next = id.clone();
            next.bound = Some(peer.writer);
            next.enrolled = peer.bound == Some(id.writer);
            n.store
                .disk
                .write("active_identity", &next)
                .map_err(Error::internal)?;
            *id = next;
        }
        Ok(())
    }
    fn fail(&self, message: String) {
        let mut h = self.health.lock();
        if h.alarm.as_ref() != Some(&message) {
            tracing::error!("active-active integrity alarm: {message}");
            h.alarm = Some(message);
        }
    }
    fn verify(&self, peer: &Hello) -> Result<()> {
        let mut h = self.health.lock();
        if let (Some(a), Some(b)) = (&h.proof, &peer.proof)
            && a.cut == b.cut
        {
            if a.digest != b.digest {
                drop(h);
                self.fail("logical digest mismatch at the same origin positions".into());
                return Err(Error::invalid("active-active logical digest mismatch"));
            }
            h.verified = Some(a.clone());
        }
        Ok(())
    }
    fn needs_pin(&self, j: &Journal, peer: &Hello) -> bool {
        if j.policy.writer != j.policy.owner || peer.hashing {
            return false;
        }
        let mut h = self.health.lock();
        // A restarted peer needs a new proof even if no user data changed.
        if !h.connected
            || h.hashing
            || (h.proof.as_ref().is_some_and(|p| p.cut == j.heads)
                && peer.proof.as_ref().is_some_and(|p| p.cut == j.heads))
            || h.pin_timer.is_some_and(|t| t.elapsed() < PIN_INTERVAL)
        {
            return false;
        }
        h.pin_timer = Some(Instant::now());
        true
    }
    fn schedule_hash(self: &Arc<Self>, state: Arc<State>, other: &Cut) {
        let j = state.dual.as_ref().unwrap();
        let mut h = self.health.lock();
        if h.hashing
            || j.queued() != 0
            || j.heads != *other
            || h.proof.as_ref().is_some_and(|p| p.cut == *other)
        {
            return;
        }
        h.hashing = true;
        let this = self.clone();
        let cut = other.clone();
        tokio::task::spawn_blocking(move || {
            match state.active_digest() {
                Ok(digest) => this.health.lock().proof = Some(Proof { cut, digest }),
                Err(e) => this.fail(e.to_string()),
            }
            this.health.lock().hashing = false;
            this.wake.notify_one();
        });
    }
}

impl Replica {
    /// Tokens identify a visibility position in one enrolled writer lifetime.
    /// They remain checkable after outbox trimming without retaining every hash.
    fn token_namespace(&self, writer: u64, sequence: u64) -> Result<String> {
        let d = self
            .dual
            .as_ref()
            .ok_or_else(|| Error::invalid("not active-active"))?;
        let id = d.identity.lock();
        let incarnation = if writer == self.config.node_id {
            id.writer
        } else if writer == 3 - self.config.node_id {
            id.bound.ok_or_else(|| Error::unavailable("not enrolled"))?
        } else {
            return Err(Error::invalid("invalid batch origin"));
        };
        Ok(crate::storage::hex(
            &encode(&(&self.config.cluster_id, incarnation, sequence)).map_err(Error::internal)?
                [..32],
        ))
    }

    pub async fn await_batch(&self, token: &str, wait_ms: usize) -> Result<bool> {
        let bad = || Error::invalid("invalid active-active batch token or timeout");
        let mut parts = token.split(':');
        let writer = parts.next().and_then(|s| s.parse().ok()).ok_or_else(bad)?;
        let sequence = parts.next().and_then(|s| s.parse().ok()).ok_or_else(bad)?;
        if wait_ms > 30000
            || sequence == 0
            || parts.next() != Some(self.token_namespace(writer, sequence)?.as_str())
            || parts.next().is_some()
        {
            return Err(bad());
        }
        let start = Instant::now();
        loop {
            self.leader()?;
            if self
                .store
                .state
                .load()
                .dual
                .as_ref()
                .unwrap()
                .head(writer)
                .sequence
                >= sequence
            {
                return Ok(true);
            }
            if start.elapsed().as_millis() >= wait_ms as u128 {
                return Ok(false);
            }
            sleep(Duration::from_millis(10)).await;
        }
    }

    pub async fn decide(&self, command: Command) -> Result<()> {
        let d = self
            .dual
            .as_ref()
            .ok_or_else(|| Error::invalid("not active-active"))?;
        let [Change::Resolve(r)] = command.changes.as_slice() else {
            return Err(Error::invalid("expected a correction"));
        };
        let cell = r.cell.clone();
        let guard = self.proposals.write().await;
        let current = self.store.state.load_full();
        let j = current.dual.as_ref().unwrap();
        if self.config.node_id != j.policy.owner {
            return Err(Error::new("25006", "corrections require catalog owner"));
        }
        if j.queued() != 0 || !d.verified_cut().is_ok_and(|cut| cut == j.heads) {
            return Err(Error::unavailable(
                "corrections require a verified common position",
            ));
        }
        let cmd = self.prepare_publish(command)?;
        let target = 3 - self.config.node_id;
        let nonce = Uuid::new_v4();
        let request = Offer {
            hello: d.hello(j),
            frames: vec![],
            reserve: Some(Fence { nonce, cell }),
            pin: false,
        };
        let answer = self
            .net
            .post::<_, Result<Hello>>(
                target,
                &self.peer(target)?,
                "sync",
                &request,
                CONNECTION_TIMEOUT,
            )
            .await
            .map_err(|_| Error::unavailable("could not reserve point on peer"))??;
        if answer.fenced != Some(nonce) || answer.heads != j.heads {
            return Err(Error::conflict());
        }
        #[cfg(feature = "test-controls")]
        crate::faults::crash(crate::faults::ACTIVE_RESERVE);
        let result = self.local_commit(cmd).await?;
        drop(guard);
        self.wait_delivery(result).await?;
        Ok(())
    }

    pub(super) fn prepare_publish(&self, cmd: Command) -> Result<Command> {
        let d = self.dual.as_ref().unwrap();
        let cfg = self.config.active_active.as_ref().unwrap();
        let snapshot = self.store.state.load();
        let j = snapshot.dual.as_ref().unwrap();
        j.validate(&snapshot, &cmd, self.config.node_id)?;
        let identity = d.identity.lock().clone();
        if !identity.enrolled {
            return Err(Error::unavailable(
                "both active-active writers must enroll before ingestion",
            ));
        }
        if d.peer_lost() && cfg.require_two_copies {
            return Err(Error::unavailable(
                "the other writer was declared lost and two copies are required",
            ));
        }
        if let Some(f) = &identity.fence {
            for change in &cmd.changes {
                if let Change::Observe(obs) = change
                    && f.cell.database == cmd.db
                    && obs.touches(&snapshot.table(&cmd.db, &obs.table)?.schema, &f.cell)?
                {
                    return Err(Error::unavailable(
                        "point is fenced during conflict resolution",
                    ));
                }
            }
        }
        let size = cmd.check_size()?;
        let h = d.health.lock();
        if h.alarm.is_some() {
            return Err(Error::unavailable(
                "active-active integrity alarm, writes fenced",
            ));
        }
        if h.free
            .is_some_and(|b| b < cfg.reserve_bytes.saturating_add(size as u64))
        {
            return Err(Error::new("53300", "active-active disk reserve reached"));
        }
        if matches!(
            cmd.changes.first(),
            Some(Change::CreateDatabase | Change::Schema { .. } | Change::Resolve(_))
        ) && !h.connected
        {
            return Err(Error::unavailable(
                "active-active schema creation and corrections require both writers",
            ));
        }
        drop(h);
        let outer = Action::publish(cmd, cfg.max_queue_bytes)?;
        if let [Change::Journal(action)] = outer.changes.as_slice()
            && let Action::Publish { payload, .. } = action.as_ref()
            && j.queued().saturating_add(payload.len() as u64) > cfg.max_queue_bytes
        {
            return Err(Error::new(
                "53300",
                "active-active delivery queue full, reconnect peer or increase capacity",
            ));
        }
        Ok(outer)
    }
    pub async fn wait_delivery(&self, mut applied: Applied) -> Result<Applied> {
        let (Some(d), Some(b)) = (&self.dual, &mut applied.batch) else {
            return Ok(applied);
        };
        let policy = self.config.active_active.as_ref().unwrap();
        b.digest = self.token_namespace(b.writer, b.sequence)?;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(policy.ack_timeout_ms);
        if d.health.lock().connected {
            d.wake.notify_one();
        }
        loop {
            let notified = d.delivered.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let delivered = {
                let state = self.store.state.load();
                let j = state.dual.as_ref().unwrap();
                j.delivered(b)
            };
            if delivered {
                b.copies = 2;
                break;
            }
            if (!policy.require_two_copies && !d.health.lock().connected)
                || tokio::time::timeout_at(deadline, notified).await.is_err()
            {
                b.copies = 1;
                if policy.require_two_copies {
                    d.health.lock().last_copies = Some(1);
                    return Err(Error::unavailable(format!(
                        "locally committed batch {}:{}:{}, second copy unconfirmed, check the batch before retrying and reuse the request ID where supported",
                        b.writer, b.sequence, b.digest
                    )));
                }
                break;
            }
        }
        d.health.lock().last_copies = Some(b.copies);
        Ok(applied)
    }
    /// Permanently stop exchanging data with a destroyed writer, so that this
    /// node can export its state without the peer's agreement. There is no
    /// undo. A backup made afterwards starts a new deployment.
    pub async fn declare_peer_lost(&self) -> Result<()> {
        let d = self
            .dual
            .as_ref()
            .ok_or_else(|| Error::invalid("not an active-active writer"))?;
        let _guard = d.receiving.lock().await;
        if d.peer_lost() {
            return Ok(());
        }
        if !d.identity.lock().enrolled {
            return Err(Error::invalid("this writer has no enrolled peer"));
        }
        // Any HTTP answer proves a live process, including a refusal caused by
        // a different version or configuration.
        let target = 3 - self.config.node_id;
        let reachable = match self.net.request(target, &self.peer(target)?, "status") {
            Ok(request) => request
                .timeout(Duration::from_secs(2))
                .body(encode(&()).map_err(Error::internal)?)
                .send()
                .await
                .is_ok(),
            Err(_) => false,
        };
        if reachable {
            return Err(Error::new(
                "55000",
                "the other writer still answers, stop or isolate it first",
            ));
        }
        self.store
            .disk
            .write("active_peer_lost", &true)
            .map_err(Error::internal)?;
        d.lost.store(true, Ordering::Release);
        d.health.lock().connected = false;
        d.delivered.notify_waiters();
        Ok(())
    }
    pub async fn pause_delivery(&self, paused: bool) -> Result<()> {
        let d = self
            .dual
            .as_ref()
            .ok_or_else(|| Error::invalid("not an active-active writer"))?;
        let _guard = d.receiving.lock().await;
        if d.peer_lost() {
            return Err(Error::new(
                "55000",
                "delivery ended when the other writer was declared lost",
            ));
        }
        let mut id = d.identity.lock();
        let mut next = id.clone();
        next.paused = paused;
        self.store
            .disk
            .write("active_identity", &next)
            .map_err(Error::internal)?;
        *id = next;
        drop(id);
        if paused {
            d.health.lock().connected = false;
        }
        d.wake.notify_one();
        d.delivered.notify_waiters();
        Ok(())
    }
    pub fn dual_status(&self, d: &Coordinator) -> Json {
        let state = self.store.state.load();
        let j = state.dual.as_ref().unwrap();
        let cfg = self.config.active_active.as_ref().unwrap();
        let id = d.identity.lock().clone();
        let h = d.health.lock();
        let current = h.verified.as_ref().is_some_and(|p| p.cut == j.heads);
        let mode = if d.peer_lost() {
            "PEER_LOST"
        } else if h.alarm.is_some() {
            "BLOCKED"
        } else if id.paused {
            "PAUSED"
        } else if !id.enrolled {
            "ENROLLING"
        } else if !h.connected {
            "DISCONNECTED"
        } else if j.queued() > 0 || h.observed.as_ref() != Some(&j.heads) {
            "CATCHING_UP"
        } else if current {
            "VERIFIED"
        } else {
            "VERIFYING"
        };
        let position = |p: &Position| json!({"sequence":p.sequence.to_string(),"digest":p.digest,"bytes":p.bytes.to_string()});
        let positions = |cut: &Cut| cut.iter().map(position).collect::<Vec<_>>();
        let mut result = json!({
            "nodeId":self.config.node_id.to_string(), "peerId":(3-self.config.node_id).to_string(),
            "catalogOwnerId":j.policy.owner.to_string(),"state":mode,"connected":h.connected && !id.paused,
            "paused":id.paused,"enrolled":id.enrolled,"requireTwoCopies":cfg.require_two_copies,
            "ackTimeoutMs":cfg.ack_timeout_ms,"queueLimitBytes":cfg.max_queue_bytes.to_string(),
            "reserveBytes":cfg.reserve_bytes.to_string(),"freeBytes":h.free.map(|n|n.to_string()),
            "lastContact":h.last_contact.map(timestamp),"lastError":h.alarm.as_ref().or(h.last_error.as_ref()),
            "lastWriteCopies":h.last_copies,"positions":positions(&j.heads),"peerPositions":h.observed.as_ref().map(positions),
            "acknowledged":j.ack.sequence.to_string(),"queuedBytes":j.queued().to_string(),
            "queuedBatches":(j.local().sequence-j.ack.sequence).to_string(),
            "oldestQueuedAt":j.oldest.map(timestamp),"conflictCount":j.conflicts.to_string(),
            "requestIncidents":j.incidents.len().to_string(),
        });
        result["peerLost"] = json!(d.peer_lost());
        result["verifiedPositions"] = json!(h.verified.as_ref().map(|p| positions(&p.cut)));
        result["verifiedDigest"] = json!(h.verified.as_ref().map(|p| &p.digest));
        result["sentBytes"] = json!(h.sent.to_string());
        result["olderSqlRowsSkipped"] = json!(j.sql.skipped.to_string());
        result["receivedBytes"] = json!(h.received.to_string());
        result["sendBytesPerSecond"] = json!(h.rate);
        result["applyBytesPerSecond"] = json!(h.apply_rate);
        result["drainBytesPerSecond"] = json!(h.drain);
        result["acceptingWrites"] = json!(
            id.enrolled
                && h.alarm.is_none()
                && !(d.peer_lost() && cfg.require_two_copies)
                && j.queued() < cfg.max_queue_bytes
                && h.free.is_none_or(|b| b >= cfg.reserve_bytes)
                && self.leader().ok() == Some(j.policy.writer)
        );
        result
    }

    pub(super) async fn sync_rpc(&self, body: &[u8]) -> io::Result<Vec<u8>> {
        let d = self.dual.as_ref().ok_or_else(|| err("not active-active"))?;
        let offer: Offer = decode(body)?;
        let answer = self.receive_offer(d, offer).await;
        if let Err(e) = &answer
            && matches!(e.code.as_str(), "22023" | "XX000")
        {
            d.fail(e.to_string());
        }
        encode(&answer)
    }
    async fn receive_offer(&self, d: &Arc<Coordinator>, offer: Offer) -> Result<Hello> {
        let _lock = d.receiving.lock().await;
        self.leader()?;
        if d.health.lock().alarm.is_some() {
            return Err(Error::unavailable(
                "active-active delivery blocked by integrity alarm",
            ));
        }
        let peer = offer.hello;
        let sender = 3 - self.config.node_id;
        // A correction reserves only one key on the other writer. Wait for
        // admitted requests to finish before checking the common cut.
        let _admission = if offer.reserve.is_some() {
            Some(self.proposals.write().await)
        } else {
            None
        };
        let state = self.store.state.load_full();
        let j = state.dual.as_ref().unwrap();
        d.bind(self, &peer, j)?;
        d.verify(&peer)?;
        if offer.pin {
            if sender != j.policy.owner || !offer.frames.is_empty() || offer.reserve.is_some() {
                return Err(Error::invalid("invalid verification barrier"));
            }
            // Both admission guards expire without a persisted fence. Inbound
            // replay and ACK processing continue on the owner's other RPC.
            if let Ok(reply) = tokio::time::timeout(Duration::from_millis(250), async {
                let _guard = self.proposals.write().await;
                d.wake.notify_one();
                loop {
                    let state = self.store.state.load_full();
                    let local = state.dual.as_ref().unwrap();
                    if local.queued() == 0 {
                        let mut reply = d.hello(local);
                        if !reply.hashing
                            && local.head(sender) == &peer.heads[(sender - 1) as usize]
                        {
                            d.schedule_hash(state, &reply.heads);
                            reply.pinned = true;
                        }
                        break reply;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            {
                return Ok(reply);
            }
            return Ok(d.hello(self.store.state.load().dual.as_ref().unwrap()));
        }
        if let Some(fence) = offer.reserve {
            if sender != j.policy.owner
                || !offer.frames.is_empty()
                || peer.heads != j.heads
                || j.queued() != 0
                || !j.fields.get(&fence.cell).is_some_and(|f| f.disputed())
            {
                return Err(Error::conflict());
            }
            let mut id = d.identity.lock();
            if id.fence.is_some() {
                return Err(Error::unavailable("another correction is still pending"));
            }
            let mut next = id.clone();
            next.fence = Some(fence);
            self.store
                .disk
                .write("active_identity", &next)
                .map_err(Error::internal)?;
            *id = next;
        }
        let head = j.head(sender);
        let advertised = &peer.heads[(sender - 1) as usize];
        if peer.ack.sequence > head.sequence
            || peer.ack.sequence == head.sequence && &peer.ack != head
            || advertised.sequence == head.sequence && advertised != head
        {
            return Err(Error::invalid(
                "active-active sender and receiver disagree on durable history",
            ));
        }
        if !offer.frames.is_empty() && peer.bound.is_none() {
            return Err(Error::invalid("unenrolled writer sent mutations"));
        }
        let mut previous = peer.ack;
        for f in &offer.frames {
            f.verify(sender, &previous)?;
            if f.end.sequence > advertised.sequence
                || f.end.sequence == advertised.sequence && f.end != *advertised
                || f.end.sequence == head.sequence && f.end != *head
            {
                return Err(Error::invalid("conflicting active-active history"));
            }
            previous = f.end.clone();
        }
        for f in offer.frames {
            if f.end.sequence <= head.sequence {
                continue;
            }
            let bytes = f.payload.len() as u64;
            let command = Action::Receive(f).command(&self.config.database);
            self.local_commit(command).await?;
            #[cfg(feature = "test-controls")]
            crate::faults::crash(crate::faults::ACTIVE_RECEIVE);
            d.health.lock().received += bytes;
        }
        let mut reply = d.hello(self.store.state.load().dual.as_ref().unwrap());
        // If the operator or the owner crashed, the next fenced heartbeat
        // releases the reservation only after all of the owner's decisions
        // have been observed. Never release based on a lease timeout.
        if peer.fenced.is_some()
            && self.config.node_id == j.policy.owner
            && let Ok(_guard) = self.proposals.try_read()
            && self.store.state.load().dual.as_ref().unwrap().local()
                == &peer.heads[(j.policy.owner - 1) as usize]
        {
            reply.release = peer.fenced;
        }
        Ok(reply)
    }
}

impl Replica {
    /// Ongoing ingestion can prevent the two directions from ever observing
    /// equal heads at the same instant. Briefly pin a common applied cut in
    /// that case. No network delay or hashing keeps admission shut indefinitely.
    async fn pin_cut(&self, d: &Arc<Coordinator>) -> Result<()> {
        let _admission = self.proposals.write().await;
        let state = self.store.state.load_full();
        let j = state.dual.as_ref().unwrap();
        if j.queued() != 0 || d.identity.lock().paused {
            return Ok(());
        }
        let target = 3 - self.config.node_id;
        let offer = Offer {
            hello: d.hello(j),
            frames: vec![],
            reserve: None,
            pin: true,
        };
        let Ok(answer) = self
            .net
            .post::<_, Result<Hello>>(target, &self.peer(target)?, "sync", &offer, PIN_TIMEOUT)
            .await
        else {
            return Ok(());
        };
        let reply = answer?;
        d.bind(self, &reply, j)?;
        if reply.pinned {
            d.schedule_hash(self.store.state.load_full(), &reply.heads);
        }
        Ok(())
    }
    async fn exchange(&self, d: &Arc<Coordinator>) -> Result<bool> {
        self.leader()?;
        let source = self.config.node_id;
        let target = 3 - source;
        let peer = self.peer(target)?;
        let state = self.store.state.load_full();
        let j = state.dual.as_ref().unwrap();
        let hello = d.hello(j);
        let connected = d.health.lock().connected;
        let mut frames = vec![];
        if j.queued() > 0 && connected {
            let pinned = state.clone();
            frames = tokio::task::spawn_blocking(move || {
                let j = pinned.dual.as_ref().unwrap();
                j.window(j.ack.sequence + 1)
            })
            .await
            .map_err(Error::internal)??;
            let mut last = &hello.ack;
            for f in &frames {
                f.verify(source, last)?;
                last = &f.end;
            }
        }
        let bytes = frames.iter().map(|f| f.payload.len() as u64).sum::<u64>();
        d.health.lock().sent += bytes;
        let start = Instant::now();
        let answer = self
            .net
            .post::<_, Result<Hello>>(
                target,
                &peer,
                "sync",
                &Offer {
                    hello,
                    frames,
                    reserve: None,
                    pin: false,
                },
                CONNECTION_TIMEOUT,
            )
            .await;
        self.net.observe_peer(
            target,
            &peer,
            start,
            answer.as_ref().err().map(|e| e as &dyn std::fmt::Display),
        );
        let reply = answer.map_err(|e| Error::unavailable(e.to_string()))??;
        d.bind(self, &reply, j)?;
        d.verify(&reply)?;
        if let Some(release) = reply.release {
            let mut id = d.identity.lock();
            if id.fence.as_ref().is_some_and(|f| f.nonce == release) {
                let mut next = id.clone();
                next.fence = None;
                self.store
                    .disk
                    .write("active_identity", &next)
                    .map_err(Error::internal)?;
                *id = next;
            }
        }
        let received = &reply.heads[(source - 1) as usize];
        if received.sequence < j.ack.sequence {
            return Err(Error::invalid("peer lost already acknowledged history"));
        }
        if received != &j.ack {
            self.local_commit(Action::Acknowledge(received.clone()).command(&self.config.database))
                .await?;
            d.delivered.notify_waiters();
        }
        let current = self.store.state.load_full();
        let latest = current.dual.as_ref().unwrap();
        let behind = latest.queued() > 0;
        {
            let mut h = d.health.lock();
            h.connected = true;
            h.last_contact = Some(value::now());
            h.observed = Some(reply.heads.clone());
            h.last_error = None;
        }
        if !behind
            && d.needs_pin(latest, &reply)
            && let Ok(result) = tokio::time::timeout(PIN_TIMEOUT, self.pin_cut(d)).await
        {
            result?;
        }
        Ok(behind)
    }
}

pub async fn monitor(n: Replica) -> io::Result<()> {
    let d = n.dual.as_ref().unwrap();
    let mut disk = Instant::now();
    loop {
        if disk.elapsed() >= Duration::from_secs(5) {
            let path = n.store.disk.dir.clone();
            let free =
                tokio::task::spawn_blocking(move || crate::management::metrics::free_bytes(&path))
                    .await
                    .map_err(err)?;
            d.health.lock().free = free;
            disk = Instant::now();
        }
        {
            let state = n.store.state.load();
            let j = state.dual.as_ref().unwrap();
            let mut h = d.health.lock();
            let now = Instant::now();
            let queued = j.queued();
            if h.last_rate
                .is_none_or(|(t, ..)| t.elapsed() >= Duration::from_secs(1))
            {
                if let Some((time, sent, received, last)) = h.last_rate {
                    let dt = time.elapsed().as_secs_f64();
                    h.rate = (h.sent - sent) as f64 / dt;
                    h.apply_rate = (h.received - received) as f64 / dt;
                    h.drain = (last as f64 - queued as f64) / dt;
                }
                h.last_rate = Some((now, h.sent, h.received, queued));
            }
        }
        let stopped = d.identity.lock().paused
            || d.peer_lost()
            || d.health.lock().alarm.is_some()
            || n.net.isolated.load(Ordering::Acquire);
        let delay = if stopped {
            d.health.lock().connected = false;
            HEARTBEAT
        } else {
            match n.exchange(d).await {
                Ok(true) => Duration::from_millis(1),
                Ok(false) => HEARTBEAT,
                Err(e) => {
                    if matches!(e.code.as_str(), "22023" | "XX000") {
                        d.fail(e.to_string());
                    }
                    {
                        let mut h = d.health.lock();
                        h.connected = false;
                        h.last_error = Some(e.to_string());
                    }
                    d.delivered.notify_waiters();
                    Duration::from_secs(1)
                }
            }
        };
        tokio::select! { _ = sleep(delay) => {}, _ = d.wake.notified() => {} }
    }
}
