//! Versioned internal RPC. Elections and append messages use short calls.
//! Snapshots use a manifest, streamed Parquet files and a final installation.
use super::{
    LogId, Types, Vote,
    log::{decode, encode, err},
    machine::{Manifest, Package},
};
use crate::config::{Config, Peer};
use crate::tls::PeerClients;
use futures::StreamExt;
use openraft::{
    OptionalSend, RaftNetworkFactory, RaftNetworkV2,
    alias::SnapshotOf,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendError, VoteRequest,
        VoteResponse,
    },
};
use reqwest::RequestBuilder;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio_util::io::ReaderStream;

pub type AppendWire = Result<Option<LogId>, StreamAppendError<Types>>;

#[derive(Default)]
struct Reachability {
    last_success: Option<Instant>,
    down_since: Option<Instant>,
}

#[derive(Clone)]
pub struct Transport {
    client: PeerClients,
    pub config: Arc<Config>,
    pub contract: String,
    pub pair_epoch: Arc<AtomicU64>,
    pub isolated: Arc<AtomicBool>,
    // Heartbeats and replication use distinct Links, which Raft may recreate.
    reachability: Arc<parking_lot::Mutex<BTreeMap<u64, Reachability>>>,
    next_snapshot_chunk: Arc<tokio::sync::Mutex<tokio::time::Instant>>,
}
pub struct Link {
    net: Transport,
    id: u64,
    peer: Peer,
}
impl Transport {
    pub fn new(cfg: Arc<Config>, client: PeerClients) -> Self {
        Self {
            client,
            contract: if let Some(policy) = &cfg.active_active {
                crate::auth::token_hash(
                    &rmp_serde::to_vec(&(
                        "active-active-v4",
                        env!("CARGO_PKG_VERSION"),
                        &cfg.voters,
                        &cfg.database,
                        &cfg.accounts,
                        policy.catalog_owner,
                        policy.require_two_copies,
                    ))
                    .expect("active-active protocol settings"),
                )
            } else if cfg.pair() {
                crate::auth::token_hash(
                    &rmp_serde::to_vec(&(
                        env!("CARGO_PKG_VERSION"),
                        &cfg.voters,
                        &cfg.database,
                        &cfg.accounts,
                        cfg.pair_two_copies,
                    ))
                    .expect("pair protocol settings"),
                )
            } else {
                String::new()
            },
            config: cfg,
            pair_epoch: Arc::new(AtomicU64::new(0)),
            isolated: Arc::new(AtomicBool::new(false)),
            reachability: Default::default(),
            next_snapshot_chunk: Arc::new(tokio::sync::Mutex::new(tokio::time::Instant::now())),
        }
    }
    pub(super) fn observe_peer(
        &self,
        target: u64,
        peer: &Peer,
        started: Instant,
        failure: Option<&dyn std::fmt::Display>,
    ) {
        let mut states = self.reachability.lock();
        let state = states.entry(target).or_default();
        let node = self.config.node_id;
        if let Some(error) = failure {
            // A late timeout from an older request must not reopen an outage.
            if state.down_since.is_none() && state.last_success.is_none_or(|t| started > t) {
                state.down_since = Some(Instant::now());
                tracing::warn!(node, target, address=%peer.raft, %error, "replication peer unreachable");
            }
        } else {
            state.last_success = Some(Instant::now());
            if let Some(since) = state.down_since.take() {
                tracing::info!(node, target, address=%peer.raft, outage_ms=since.elapsed().as_millis() as u64, "replication peer reachable again");
            }
        }
    }
    pub fn request(&self, id: u64, p: &Peer, path: &str) -> io::Result<RequestBuilder> {
        if self.isolated.load(Ordering::Acquire) {
            return Err(err("network isolated"));
        }
        if self.config.local() && !p.raft.ip().is_loopback() {
            return Err(err("local-test cannot access a remote peer"));
        }
        let scheme = if self.config.local() { "http" } else { "https" };
        Ok(self
            .client
            .for_node(id, self.config.local())?
            .post(format!("{scheme}://{}/internal/{path}", p.raft))
            .header("x-monster-cluster", &self.config.cluster_id)
            .header("x-monster-pair", &self.contract)
            .header("x-monster-source", self.config.node_id)
            .header("x-monster-epoch", self.pair_epoch.load(Ordering::Acquire))
            .header("x-monster-target", id))
    }
    pub async fn post<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        id: u64,
        p: &Peer,
        path: &str,
        value: &T,
        timeout: Duration,
    ) -> io::Result<R> {
        let res = self
            .request(id, p, path)?
            .timeout(timeout)
            .body(encode(value)?)
            .send()
            .await
            .map_err(err)?
            .error_for_status()
            .map_err(err)?;
        let bytes = res.bytes().await.map_err(err)?;
        decode(&bytes)
    }
}
impl RaftNetworkFactory<Types> for Transport {
    type Network = Link;
    async fn new_client(&mut self, target: u64, node: &Peer) -> Link {
        Link {
            net: self.clone(),
            id: target,
            peer: node.clone(),
        }
    }
}
impl Link {
    // Keep the native OpenRaft error required by all RaftNetworkV2 methods.
    #[allow(clippy::result_large_err)]
    async fn send<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        path: &str,
        v: &T,
        timeout: Duration,
    ) -> Result<R, RPCError<Types>> {
        self.net
            .post(self.id, &self.peer, path, v, timeout)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
    async fn transfer(
        &self,
        vote: Vote,
        p: Package,
        timeout: Duration,
    ) -> io::Result<SnapshotResponse<Types>> {
        let m: &Manifest = &p.manifest;
        let need: Vec<String> = self
            .net
            .post(self.id, &self.peer, "snapshot/start", &(vote, m), timeout)
            .await?;
        let pieces = p
            .state
            .files()
            .map(|b| (&b.meta.hash, b))
            .collect::<std::collections::BTreeMap<_, _>>();
        for hash in need {
            let b = pieces
                .get(&hash)
                .ok_or_else(|| err("peer requested unknown snapshot segment"))?;
            let file = tokio::fs::File::open(&b.path).await?;
            let rate = self.net.config.snapshot_bytes_per_second;
            let clock = self.net.next_snapshot_chunk.clone();
            let stream = ReaderStream::with_capacity(file, 128 * 1024).then(move |chunk| {
                let clock = clock.clone();
                async move {
                    let bytes = chunk?;
                    let deadline = {
                        let mut next = clock.lock().await;
                        let deadline = (*next).max(tokio::time::Instant::now());
                        *next =
                            deadline + Duration::from_secs_f64(bytes.len() as f64 / rate as f64);
                        deadline
                    };
                    tokio::time::sleep_until(deadline).await;
                    Ok::<_, io::Error>(bytes)
                }
            });
            let body = reqwest::Body::wrap_stream(stream);
            self.net
                .request(
                    self.id,
                    &self.peer,
                    &format!("snapshot/file/{}/{hash}", m.id),
                )?
                .timeout(timeout.saturating_add(Duration::from_secs(b.meta.size.div_ceil(rate))))
                .header("content-length", b.meta.size)
                .body(body)
                .send()
                .await
                .map_err(err)?
                .error_for_status()
                .map_err(err)?;
            tokio::task::yield_now().await;
        }
        self.net
            .post(self.id, &self.peer, "snapshot/finish", &m.id, timeout)
            .await
    }
}
impl RaftNetworkV2<Types> for Link {
    type SnapshotData = Package;
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        opt: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        let started = Instant::now();
        let response = self
            .net
            .post(self.id, &self.peer, "append", &rpc, opt.hard_ttl())
            .await;
        let result: AppendWire = match response {
            Ok(result) => {
                self.net.observe_peer(self.id, &self.peer, started, None);
                result
            }
            Err(error) => {
                self.net
                    .observe_peer(self.id, &self.peer, started, Some(&error));
                // Identify only errors already reported here to the CLI log filter.
                let reported = err(format!("MonsterDB append RPC: {error}"));
                return Err(RPCError::Unreachable(Unreachable::new(&reported)));
            }
        };
        Ok(result.map_err(Into::into))
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        opt: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        self.send("vote", &rpc, opt.hard_ttl()).await
    }
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Types>,
        opt: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        self.send("pre-vote", &rpc, opt.hard_ttl()).await
    }
    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: SnapshotOf<Types, Package>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        tokio::select! {
            closed=cancel=>Err(StreamingError::Closed(closed)),
            result=self.transfer(vote,snapshot.snapshot,option.hard_ttl())=>result.map_err(|e|StreamingError::Unreachable(Unreachable::new(&e))),
        }
    }
}
