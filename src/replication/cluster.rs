use super::{
    Types,
    install::Incoming,
    log::{Disk, Log},
    machine::{Machine, Store},
    network::{SNAPSHOT_STALL, Transport},
};
use crate::{
    config::{Config, Peer},
    engine::{Applied, Change, Command, State},
    error::{Error, Result},
    sql::session::Backend,
};
use openraft::{Raft, RaftMetrics, ReadPolicy, SnapshotPolicy};
use serde::Serialize;
use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

/// Uncheckpointed changes to keep in memory before clients have to wait.
const CLIENT_BYTES: u64 = 256 << 20;
/// Extra room for changes that the other active-active writer has committed.
const PEER_BYTES: u64 = 64 << 20;
const READ_TIME: Duration = Duration::from_secs(2);
const WRITE_TIME: Duration = Duration::from_secs(5);
/// Wait this long for a new leader before a request fails. This covers a
/// planned handover. Nothing has been proposed at that point.
const LEADER_TIME: Duration = Duration::from_millis(700);

/// Rejected before the proposal, so the same command can go to the new leader.
fn moved() -> Error {
    Error::new("53300", "nothing was committed, leadership changed, retry")
}

#[derive(Clone)]
pub struct Replica {
    pub dual: Option<Arc<super::dual::Coordinator>>,
    pub pair: Option<Arc<super::pair::Pair>>,
    pub monitor: Arc<crate::management::Monitor>,
    pub queries: Arc<crate::query_log::QueryLog>,
    pub(crate) proposals: Arc<tokio::sync::RwLock<()>>,
    pub(crate) membership: Arc<tokio::sync::Mutex<()>>,
    pub(crate) verification: Arc<parking_lot::Mutex<super::membership::Pin>>,
    pub config: Arc<Config>,
    pub store: Arc<Store>,
    pub raft: Raft<Types, Machine>,
    pub net: Transport,
    pub receiving: Arc<tokio::sync::Mutex<Option<Incoming>>>,
    pub writes: Arc<tokio::sync::Semaphore>,
    pub(super) numbers: Arc<super::numbers::Numbers>,
}
#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct Status {
    pub cluster_id: String,
    pub node_id: u64,
    pub leader_id: Option<u64>,
    pub term: u64,
    pub role: String,
    pub voters: Vec<u64>,
    pub commit_index: u64,
    pub applied_index: u64,
    pub durable_index: u64,
    pub checkpoint_index: u64,
    pub ready: bool,
    pub waiting_index: u64,
    pub isolated: bool,
    pub snapshot_bytes: u64,
    pub snapshot_total: u64,
    pub snapshot_index: u64,
    /// Peers refused because they run another version.
    pub incompatible_peers: std::collections::BTreeMap<u64, String>,
}
impl Replica {
    pub async fn new(
        config: Arc<Config>,
        client: crate::tls::PeerClients,
        bootstrap: bool,
        startup: &crate::activity::Startup,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        if bootstrap && config.node_id != 1 && !config.dual() {
            anyhow::bail!("only node 1 may bootstrap a new cluster")
        }
        tracing::info!(
            "opening data directory {} and checking the Raft log",
            config.data_dir.display()
        );
        let disk = Disk::open(&config)?;
        if config.pair() {
            super::pair::recover(&config, &disk)?;
        }
        let store = Store::open(
            disk.clone(),
            &config.database,
            config.startup_verification,
            startup,
        )?;
        let net = Transport::new(config.clone(), client);
        if config.pair() {
            net.pair_epoch.store(
                super::pair::initial_epoch(&disk)?,
                std::sync::atomic::Ordering::Release,
            );
        }
        let options = openraft::Config {
            cluster_name: config.cluster_id.clone(),
            heartbeat_interval: config.election.heartbeat_ms,
            election_timeout_min: config.election.timeout_min_ms,
            election_timeout_max: config.election.timeout_max_ms,
            // Per file, in addition to the time for its contents.
            install_snapshot_timeout: if config.pair() {
                3_600_000
            } else {
                SNAPSHOT_STALL.as_millis() as u64
            },
            max_payload_entries: 64,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(config.checkpoint_interval),
            replication_lag_threshold: config.checkpoint_interval.max(64),
            max_in_snapshot_log_to_keep: config.retained_logs,
            purge_batch_size: 1,
            ..Default::default()
        }
        .validate()?;
        startup.enter(crate::activity::Phase::ApplyingLog);
        tracing::info!("starting Raft and applying remaining log entries");
        let raft = Raft::new(
            config.node_id,
            Arc::new(options),
            net.clone(),
            Log(disk),
            Machine(store.clone()),
        )
        .await?;
        if bootstrap {
            if raft.is_initialized().await? {
                anyhow::bail!("refusing to bootstrap initialized storage")
            }
            let mut initial = config.initial()?;
            if config.dual() {
                initial.retain(|id, _| *id == config.node_id);
            }
            if config.pair() {
                initial.remove(&2);
            }
            raft.initialize(initial).await?;
        }
        let pair = if config.pair() {
            Some(Arc::new(super::pair::Pair::open(
                &config,
                &store.disk,
                bootstrap,
            )?))
        } else {
            None
        };
        let dual = if config.dual() {
            Some(Arc::new(super::dual::Coordinator::open(
                &store.disk,
                config.active_active.as_ref().unwrap(),
            )?))
        } else {
            None
        };
        Ok(Self {
            dual,
            pair,
            monitor: Default::default(),
            queries: Arc::new(crate::query_log::QueryLog::new(config.query_log.entries)),
            proposals: Default::default(),
            membership: Default::default(),
            verification: Default::default(),
            config,
            store,
            raft,
            net,
            receiving: Default::default(),
            writes: Arc::new(tokio::sync::Semaphore::new(64)),
            numbers: Default::default(),
        })
    }
    pub fn metrics(&self) -> RaftMetrics<Types> {
        use openraft::type_config::async_runtime::WatchReceiver;
        self.raft.metrics().borrow_watched().clone()
    }
    pub fn peer(&self, id: u64) -> Result<Peer> {
        self.metrics()
            .membership_config
            .get_node(&id)
            .cloned()
            .or_else(|| self.config.member(id).ok())
            .ok_or_else(|| Error::unavailable("unknown peer"))
    }
    pub fn status(&self) -> Status {
        let m = self.metrics();
        let voters = m
            .committed_membership_config
            .voter_ids()
            .collect::<Vec<_>>();
        let commit = m.local_committed.map_or(0, |v| v.index);
        let applied = m.last_applied.map_or(0, |v| v.index);
        let isolated = self.net.isolated.load(Ordering::Acquire);
        let ready = m.running_state.is_ok()
            && self.recovered(&m)
            && self.store.disk.fault.get().is_none()
            && (self.config.pair()
                || (m.current_leader.is_some()
                    && voters.contains(&self.config.node_id)
                    && (!isolated || self.config.dual())))
            && m.last_applied.is_some()
            && applied >= commit;
        let s = &self.store;
        Status {
            cluster_id: self.config.cluster_id.clone(),
            node_id: self.config.node_id,
            leader_id: m.current_leader,
            term: m.current_term,
            role: format!("{:?}", m.state).to_uppercase(),
            voters,
            commit_index: commit,
            applied_index: applied,
            durable_index: s.disk.durable.load(Ordering::Acquire),
            checkpoint_index: s.checkpoint.load(Ordering::Acquire),
            waiting_index: s.disk.gate.waiting.load(Ordering::Acquire),
            isolated,
            ready,
            snapshot_bytes: s.transfer_bytes.load(Ordering::Acquire),
            snapshot_total: s.transfer_total.load(Ordering::Acquire),
            snapshot_index: s.transfer_index.load(Ordering::Acquire),
            incompatible_peers: self.net.incompatible(),
        }
    }
    // Let replication and elections run, but keep clients behind the
    // pre-crash tail. A higher-term commit can replace a conflicting suffix
    // at a lower index, so compare full log IDs, not just indexes.
    fn recovered(&self, m: &RaftMetrics<Types>) -> bool {
        m.last_applied >= self.store.disk.recover_through
    }
    pub fn leader(&self) -> Result<u64> {
        let m = self.metrics();
        if self.net.isolated.load(Ordering::Acquire) && !self.config.dual()
            || m.running_state.is_err()
            || self.store.disk.fault.get().is_some()
        {
            return Err(Error::unavailable("node unavailable"));
        }
        if !self.recovered(&m) {
            return Err(Error::unavailable("recovering Raft log"));
        }
        if !m
            .committed_membership_config
            .voter_ids()
            .any(|id| id == self.config.node_id)
        {
            return Err(Error::unavailable("node is not an active voter"));
        }
        if !self.config.pair()
            && !self.config.dual()
            && !self.config.single()
            && (m.committed_membership_config.voter_ids().count() < 2
                || m.membership_config.voter_ids().count() < 2)
        {
            return Err(Error::unavailable("two durable voters required"));
        }
        m.current_leader
            .ok_or_else(|| Error::unavailable("leader election in progress"))
    }
    /// Whether to repeat a step without side effects while the leader changes.
    async fn unsettled<T: Sync>(&self, result: &Result<T>, since: Instant) -> bool {
        let wait = matches!(result, Err(e) if e.code == "57P03")
            && !self.config.single()
            && !self.config.pair()
            && !self.config.dual()
            && !self.net.isolated.load(Ordering::Acquire)
            && since.elapsed() < LEADER_TIME;
        if wait {
            sleep(Duration::from_millis(20)).await;
        }
        wait
    }
    /// Current position of the log, confirmed by the leader.
    async fn read_index(&self) -> Result<u64> {
        let id = self.leader()?;
        if id == self.config.node_id {
            return self.barrier().await;
        }
        self.net
            .post::<_, Result<u64>>(
                id,
                &self.peer(id)?,
                "barrier",
                &(),
                READ_TIME + Duration::from_millis(300),
            )
            .await
            .map_err(|_| Error::unavailable("leader unreachable"))?
    }
    pub async fn barrier(&self) -> Result<u64> {
        self.allow_write()?;
        if self.leader()? != self.config.node_id {
            return Err(Error::unavailable("leadership changed"));
        }
        timeout(
            READ_TIME,
            self.raft.ensure_linearizable(ReadPolicy::ReadIndex),
        )
        .await
        .map_err(|_| Error::unavailable("read quorum unavailable"))?
        .map_err(|_| Error::unavailable("leader could not confirm read quorum"))?;
        Ok(self.store.state.load().index)
    }
    /// Inspect the file on the writer before acquiring any proposal locks.
    /// A slow or offline peer only affects the optional client notice.
    pub(super) async fn inspect_external(
        &self,
        name: &str,
        location: &str,
    ) -> Result<(Arc<crate::external::Definition>, bool)> {
        self.allow_write()?;
        if self.leader()? != self.config.node_id {
            return Err(moved());
        }
        let definition = self.store.disk.external.define(name, location).await?;
        // Include learners and the second writer or passive node in pair modes.
        let request = (location, &definition.identity);
        let probes = crate::management::metrics::members(self)
            .into_iter()
            .filter(|&id| id != self.config.node_id)
            .map(|id| {
                let request = &request;
                async move {
                    let Ok(peer) = self.peer(id) else {
                        return false;
                    };
                    self.net
                        .post::<_, bool>(
                            id,
                            &peer,
                            "external-probe",
                            request,
                            Duration::from_millis(300),
                        )
                        .await
                        .unwrap_or(false)
                }
            });
        let warn = futures::future::join_all(probes).await.contains(&false);
        if warn {
            tracing::warn!(
                table = name,
                "external file could not be verified on all peers"
            );
        }
        if self.leader()? != self.config.node_id {
            return Err(moved());
        }
        Ok((definition, warn))
    }

    pub async fn submit(&self, command: Command) -> Result<Applied> {
        let proposal = self.proposals.read().await;
        self.propose(proposal, command).await
    }
    /// An approved plan belongs to one writer and term. Recheck after waiting
    /// for the proposal lock and never forward this submission to a new leader.
    pub(crate) async fn submit_prepared(
        &self,
        command: Command,
        expected: (u64, Option<u64>),
    ) -> Result<Applied> {
        // DROP DATABASE is addressed by name and its revision starts over on
        // recreation. Drain earlier proposals and hold the gate through this
        // destructive commit. No catalog generation is added to the wire format.
        if matches!(command.changes.as_slice(), [Change::DropDatabase]) {
            let _gate = self.proposals.write().await;
            self.check_prepared(&command, expected)?;
            self.allow_write()?;
            if self.dual.is_some() {
                return Err(Error::unsupported("active-active requires stable schemas"));
            }
            self.require_copies(&command)?;
            return self.local_commit(command).await;
        }
        let proposal = self.proposals.read().await;
        self.check_prepared(&command, expected)?;
        self.propose(proposal, command).await
    }
    fn check_prepared(&self, command: &Command, expected: (u64, Option<u64>)) -> Result<()> {
        let status = self.status();
        if expected != (status.term, self.pair.as_ref().map(|p| p.epoch()))
            || status.leader_id != Some(self.config.node_id)
        {
            return Err(Error::new("STALE_PLAN", "writer changed before submission"));
        }
        if let Some(revision) = command.catalog {
            let snapshot = self.store.state.load();
            let db = snapshot.database(&command.db)?;
            if db.loaded_at_index > command.base || db.revision != revision {
                return Err(Error::new(
                    "STALE_PLAN",
                    "catalog changed before submission",
                ));
            }
        }
        Ok(())
    }
    async fn propose(
        &self,
        _proposal: tokio::sync::RwLockReadGuard<'_, ()>,
        command: Command,
    ) -> Result<Applied> {
        self.allow_write()?;
        if self.dual.is_some() {
            let cmd = self.prepare_publish(command)?;
            let applied = self.local_commit(cmd).await?;
            drop(_proposal);
            return self.wait_delivery(applied).await;
        }
        self.require_copies(&command)?;
        self.local_commit(command).await
    }
    pub(super) async fn local_commit(&self, command: Command) -> Result<Applied> {
        if self.leader()? != self.config.node_id {
            return Err(moved());
        }
        // Startup, backups and connections without a database name rely on it.
        if command.db == self.config.database
            && command
                .changes
                .iter()
                .any(|c| matches!(c, Change::DropDatabase))
        {
            return Err(Error::new(
                "55006",
                "the default database of the node configuration cannot be dropped",
            ));
        }
        // The peer's changes and acknowledgments are already serialized. Client
        // load must not exhaust their capacity and look like a broken link.
        let action = match command.changes.as_slice() {
            [Change::Journal(action)] => Some(action.as_ref()),
            _ => None,
        };
        let (reserved, limit) = match action {
            Some(crate::active::Action::Acknowledge(_)) => (true, u64::MAX),
            Some(crate::active::Action::Receive(_)) => (true, CLIENT_BYTES + PEER_BYTES),
            _ => (false, CLIENT_BYTES),
        };
        let _permit = if reserved {
            None
        } else {
            Some(
                self.writes
                    .try_acquire()
                    .map_err(|_| Error::new("53300", "write queue is full"))?,
            )
        };
        let grows = match action {
            Some(action) => !matches!(action, crate::active::Action::Acknowledge(_)),
            None => command
                .changes
                .iter()
                .any(|c| matches!(c, Change::Write { .. })),
        };
        if grows {
            crate::slices::admit(&self.store, !reserved).await?;
            if action.is_none() {
                let state = self.store.state.load();
                state.admit_rows(&command, self.store.disk.table_limit)?;
            }
        }
        let size = if let Some(action) = action {
            match action {
                crate::active::Action::Publish { payload, .. } => payload.len(),
                crate::active::Action::Receive(f) => f.payload.len(),
                crate::active::Action::Acknowledge(_) => 0,
            }
        } else {
            command.check_size()?
        };
        if self.store.state.load().pending_bytes + size as u64 > limit {
            let _ = self.raft.trigger().snapshot().await;
            return Err(Error::new("53300", "checkpoint required, retry later"));
        }
        let response = timeout(WRITE_TIME, self.raft.client_write(command))
            .await
            .map_err(|_| Error::unavailable("commit outcome unknown after timeout"))?
            .map_err(|_| Error::unavailable("leadership changed, commit outcome unknown"))?;
        if self.pair.is_some() {
            self.ack_pair(response.log_id.index).await?;
        }
        response.data
    }
    pub async fn checkpoint(&self, compact: bool) -> Result<u64> {
        let target = self.store.state.load().index;
        let request = if compact {
            self.store
                .compaction_requested
                .fetch_add(1, Ordering::AcqRel)
                + 1
        } else {
            0
        };
        timeout(Duration::from_secs(120), async {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            while self.store.checkpoint.load(Ordering::Acquire) < target
                || self.store.compaction_published.load(Ordering::Acquire) < request
            {
                tokio::select! {
                    _=tick.tick()=>{
                        self.raft.trigger().snapshot().await.map_err(Error::internal)?;
                    }
                    _=sleep(Duration::from_millis(20))=>{}
                }
                if self.metrics().running_state.is_err() {
                    return Err(Error::internal("snapshot failed"));
                }
            }
            Ok(target)
        })
        .await
        .map_err(|_| Error::unavailable("checkpoint timed out"))?
    }
}
#[async_trait::async_trait]
impl Backend for Replica {
    fn query_log(&self) -> Option<&crate::query_log::QueryLog> {
        Some(&self.queries)
    }
    fn pair_role(&self) -> Option<(u64, bool)> {
        self.pair
            .as_ref()
            .map(|p| (p.epoch(), self.allow_write().is_ok()))
    }
    async fn read(&self) -> Result<Arc<State>> {
        if self.pair.is_some() && self.allow_write().is_err() {
            let s = self.store.state.load_full();
            if s.index == 0
                || self.store.disk.fault.get().is_some()
                || self.metrics().running_state.is_err()
            {
                return Err(Error::unavailable("pair snapshot unavailable"));
            }
            return Ok(s);
        }
        let begun = Instant::now();
        let height = loop {
            let result = self.read_index().await;
            if !self.unsettled(&result, begun).await {
                break result?;
            }
        };
        timeout(READ_TIME, async {
            loop {
                let pinned = self.store.state.load_full();
                if pinned.index >= height {
                    return pinned;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| Error::unavailable("local replica still catching up"))
    }
    async fn external(
        &self,
        _: &crate::engine::Database,
        name: &str,
        location: &str,
    ) -> Result<(Arc<crate::external::Definition>, bool)> {
        self.allow_write()?;
        let leader = self.leader()?;
        if leader == self.config.node_id {
            return self.inspect_external(name, location).await;
        }
        if self.config.pair() || self.config.dual() {
            return Err(Error::new(
                "25006",
                "create the external table on the catalog writer",
            ));
        }
        self.net
            .post(
                leader,
                &self.peer(leader)?,
                "external-definition",
                &(name, location),
                crate::external::TIMEOUT + Duration::from_secs(1),
            )
            .await
            .map_err(|_| Error::unavailable("cannot inspect external file on leader"))?
    }
    async fn numbers(&self, db: &str, table: &str, column: usize, count: i64) -> Result<i64> {
        self.allow_write()?;
        let begun = Instant::now();
        loop {
            let result = self.take_numbers(db, table, column, count).await;
            if !self.unsettled(&result, begun).await {
                return result;
            }
        }
    }
    fn packs(&self) -> bool {
        !self.config.dual()
    }
    fn settles(&self) -> bool {
        !self.config.pair() && !self.config.dual()
    }
    async fn commit(&self, command: Command) -> Result<Applied> {
        self.allow_write()?;
        let begun = Instant::now();
        while self.unsettled(&self.leader(), begun).await {}
        let mut retry = !self.config.pair() && !self.config.dual();
        loop {
            let id = self.leader()?;
            if id == self.config.node_id {
                // A planned handover may finish while this write waits.
                let proposal = self.proposals.read().await;
                if retry && self.leader()? != id {
                    retry = false;
                    continue;
                }
                return self.propose(proposal, command).await;
            }
            if self.config.pair() {
                return Err(Error::new("25006", "pair writes are never forwarded"));
            }
            command.check_size()?;
            let result: Result<Applied> = self
                .net
                .post(
                    id,
                    &self.peer(id)?,
                    "submit",
                    &command,
                    WRITE_TIME + Duration::from_millis(500),
                )
                .await
                .map_err(|_| {
                    Error::unavailable("commit outcome unknown after leader connection failure")
                })?;
            if retry && result.as_ref().is_err_and(|e| *e == moved()) {
                retry = false;
                // The old leader has already seen the new one.
                sleep(Duration::from_millis(50)).await;
                continue;
            }
            return result;
        }
    }
}
