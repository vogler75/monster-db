//! Explicit, authenticated membership changes. Provision peer endpoints in
//! node configurations, admit without a vote, then compare pinned snapshots
//! at one read index before the joint-consensus promotion.
use super::cluster::Replica;
use crate::{
    auth::{self, Identity},
    config::Peer,
    engine::State,
    error::{Error, Result},
    server::App,
    table::Scan,
};
use axum::{Json, extract::State as AxumState, http::HeaderMap};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{Arc, OnceLock, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::{
    sync::Notify,
    time::{sleep, timeout},
};

pub type Pin = Option<Pinned>;
/// A snapshot held for a comparison. The first check starts hashing it.
/// Later checks only ask for progress, so a lost reply costs nothing.
pub struct Pinned {
    nonce: String,
    pub touched: Instant,
    state: Option<Arc<State>>,
    job: Arc<Job>,
}
#[derive(Default)]
struct Job {
    scan: OnceLock<Arc<Scan>>,
    result: OnceLock<Result<String>>,
    done: Notify,
}
impl Drop for Pinned {
    fn drop(&mut self) {
        if let Some(scan) = self.job.scan.get() {
            scan.cancelled.store(true, Ordering::Release);
        }
    }
}
#[derive(Serialize, Deserialize)]
pub struct Check {
    rows: u64,
    digest: Option<String>,
}
const QUICK: Duration = Duration::from_secs(3);
/// Give up only if the other node reports no further rows for this long.
#[cfg(not(feature = "test-controls"))]
const STALLED: Duration = Duration::from_secs(60);
#[cfg(feature = "test-controls")]
const STALLED: Duration = Duration::from_secs(3);
/// Writes wait for the comparison before a planned switch. Keep it bounded.
const SWITCH_LIMIT: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    pub cluster_id: String,
    pub action: Action,
    pub node_id: u64,
    pub expected_voters: BTreeSet<u64>,
    pub replace_id: Option<u64>,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Learn,
    Verify,
    Promote,
    Remove,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    node_id: u64,
    action: Action,
    committed_index: u64,
    comparison_index: Option<u64>,
    fingerprint: Option<String>,
    voters: BTreeSet<u64>,
}
#[derive(Serialize, Deserialize, PartialEq)]
pub struct Hello {
    pub node_id: u64,
    pub peer: Peer,
    pub database: String,
    pub cluster_id: String,
    pub version: String,
    pub initial: Vec<std::net::SocketAddr>,
    pub standalone: bool,
    pub authority: String,
}
impl Hello {
    pub fn own(n: &Replica) -> Self {
        let c = &n.config;
        Self {
            node_id: c.node_id,
            peer: c.peer(),
            database: c.database.clone(),
            cluster_id: c.cluster_id.clone(),
            version: env!("CARGO_PKG_VERSION").into(),
            initial: c.voters.clone(),
            standalone: c.single(),
            authority: auth::token_hash(&rmp_serde::to_vec(&c.accounts).expect("account records")),
        }
    }
}

pub fn pin(n: &Replica, nonce: String, index: u64) -> bool {
    let s = n.store.state.load_full();
    if s.index != index {
        return false;
    }
    *n.verification.lock() = Some(Pinned {
        nonce,
        touched: Instant::now(),
        state: Some(s),
        job: Default::default(),
    });
    true
}
pub async fn digest(n: &Replica, nonce: &str, reuse: bool) -> Result<Check> {
    let job = {
        let mut slot = n.verification.lock();
        let pin = slot
            .as_mut()
            .filter(|p| p.nonce == nonce)
            .ok_or_else(|| Error::unavailable("missing verification pin"))?;
        pin.touched = Instant::now();
        if let Some(state) = pin.state.take() {
            let scan = Arc::new(Scan {
                reuse,
                ..Default::default()
            });
            let _ = pin.job.scan.set(scan.clone());
            let job = pin.job.clone();
            let work = n.store.work.verifying.start();
            tokio::task::spawn_blocking(move || {
                let _work = work;
                let _ = job.result.set(state.fingerprint_with(&scan));
                job.done.notify_waiters();
            });
        }
        pin.job.clone()
    };
    // Answer quickly while hashing continues in the background.
    let done = job.done.notified();
    tokio::pin!(done);
    done.as_mut().enable();
    if job.result.get().is_none() {
        let _ = timeout(Duration::from_secs(1), done).await;
    }
    Ok(Check {
        rows: job.scan.get().map_or(0, |s| s.rows.load(Ordering::Acquire)),
        digest: job.result.get().cloned().transpose()?,
    })
}

/// Reuse skips ranges that both processes have hashed and not changed since.
pub(super) async fn compare(
    n: &Replica,
    id: u64,
    peer: &Peer,
    reuse: bool,
) -> Result<(u64, String)> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let state = loop {
        n.barrier().await?;
        if Instant::now() > deadline {
            return Err(Error::unavailable(
                "learner has not caught up, retry verification",
            ));
        }
        let status: super::cluster::Status = n
            .net
            .post(id, peer, "status", &(), QUICK)
            .await
            .map_err(|_| Error::unavailable("learner unavailable"))?;
        if status.applied_index + 32 >= n.store.state.load().index {
            // Existing proposals drain. Block new proposals only while both
            // sides acquire immutable references. Hashing does not stall writes.
            let gate = n.proposals.write().await;
            let s = n.store.state.load_full();
            let held: bool = n
                .net
                .post(id, peer, "pin", &(&nonce, s.index), QUICK)
                .await
                .map_err(|_| Error::unavailable("could not pin learner state"))?;
            drop(gate);
            if held {
                break s;
            }
        }
        sleep(Duration::from_millis(80)).await;
    };
    compare_pinned(n, id, peer, state, nonce, reuse, None).await
}

/// Caller holds the proposal gate and has already checked peer progress.
pub(super) async fn compare_locked(n: &Replica, id: u64, peer: &Peer) -> Result<()> {
    let state = n.store.state.load_full();
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let held: bool = n
        .net
        .post(id, peer, "pin", &(&nonce, state.index), QUICK)
        .await
        .map_err(|_| Error::unavailable("pair verification unavailable"))?;
    if !held {
        return Err(Error::unavailable("peer moved during switch"));
    }
    compare_pinned(n, id, peer, state, nonce, true, Some(SWITCH_LIMIT))
        .await
        .map(|_| ())
}
async fn compare_pinned(
    n: &Replica,
    id: u64,
    peer: &Peer,
    state: Arc<State>,
    nonce: String,
    reuse: bool,
    limit: Option<Duration>,
) -> Result<(u64, String)> {
    let index = state.index;
    let _verification = n.store.work.verifying.start();
    let scan = Arc::new(Scan {
        reuse,
        ..Default::default()
    });
    let hashing = scan.clone();
    let (here, there) = tokio::join!(
        tokio::task::spawn_blocking(move || state.fingerprint_with(&hashing)),
        async {
            let result = remote_digest(n, id, peer, &nonce, reuse, limit).await;
            if result.is_err() {
                scan.cancelled.store(true, Ordering::Release);
            }
            result
        }
    );
    let remote = there?;
    let local = here.map_err(Error::internal)??;
    if local != remote {
        return Err(Error::new(
            "XX001",
            format!("different data at index {index}, do not promote"),
        ));
    }
    n.barrier().await?;
    Ok((index, local))
}
/// Poll the peer until its digest is ready. Short network failures and long
/// comparisons are fine as long as the number of hashed rows keeps growing.
async fn remote_digest(
    n: &Replica,
    id: u64,
    peer: &Peer,
    nonce: &str,
    reuse: bool,
    limit: Option<Duration>,
) -> Result<String> {
    let started = Instant::now();
    let mut progress = (started, 0);
    loop {
        match n
            .net
            .post::<_, Result<Check>>(id, peer, "verify-pin", &(nonce, reuse), QUICK)
            .await
        {
            Ok(answer) => {
                let check = answer?;
                if let Some(digest) = check.digest {
                    return Ok(digest);
                }
                if check.rows > progress.1 {
                    progress = (Instant::now(), check.rows);
                }
            }
            Err(_) => sleep(Duration::from_millis(200)).await,
        }
        if progress.0.elapsed() > STALLED || limit.is_some_and(|l| started.elapsed() > l) {
            return Err(Error::unavailable(
                "verification made no progress, repeat the comparison",
            ));
        }
    }
}
fn check(n: &Replica, id: &Identity, edit: &Edit) -> Result<()> {
    let c = &n.config;
    if !id.cluster_admin()
        || edit.cluster_id != c.cluster_id
        || !c.local()
            && !c
                .accounts
                .iter()
                .any(|a| a.id == id.id && a.role == id.role && a.databases == id.databases)
    {
        return Err(Error::forbidden());
    }
    if c.single() || c.pair() || c.dual() {
        return Err(Error::unsupported(
            "standalone and pair modes do not support cluster changes, including active-active",
        ));
    }
    if edit.node_id == 0 || (edit.action != Action::Promote && edit.replace_id.is_some()) {
        return Err(Error::invalid("invalid membership edit"));
    }
    Ok(())
}
pub async fn apply(n: &Replica, actor: &Identity, edit: &Edit) -> Result<Outcome> {
    check(n, actor, edit)?;
    let _edit = n
        .membership
        .try_lock()
        .map_err(|_| Error::new("53300", "membership change in progress"))?;
    n.barrier().await?;
    let m = n.metrics();
    let membership = &m.committed_membership_config;
    let mut voters = membership.voter_ids().collect::<BTreeSet<_>>();
    if voters != edit.expected_voters {
        return Err(Error::conflict());
    }
    let id = edit.node_id;
    let voter = voters.contains(&id);
    let member = membership.get_node(&id);
    let mut comparison = None;
    let mut fingerprint = None;
    let mut index = n.store.state.load().index;
    let retry = |e: String| {
        Error::unavailable(format!(
            "membership operation interrupted, check current status: {e}"
        ))
    };
    if edit.action == Action::Learn {
        if member.is_some() {
            return Err(Error::invalid("node is already a member"));
        }
        let peer = n
            .config
            .peers
            .get(&id)
            .ok_or_else(|| Error::invalid("provision the new node in peers before admission"))?
            .clone();
        if id <= n.config.voters.len() as u64 {
            return Err(Error::invalid("use a new node ID"));
        }
        let actual: Hello =
            n.net
                .post(id, &peer, "hello", &(), QUICK)
                .await
                .map_err(|_| match n.net.incompatible().get(&id) {
                    Some(version) => Error::invalid(format!(
                        "candidate node runs MonsterDB {version}, this cluster runs {}",
                        env!("CARGO_PKG_VERSION")
                    )),
                    None => Error::unavailable("candidate node unreachable or rejected"),
                })?;
        if actual
            != (Hello {
                node_id: id,
                peer: peer.clone(),
                ..Hello::own(n)
            })
        {
            return Err(Error::invalid(
                "candidate configuration or access policy differs",
            ));
        }
        // With a short log Raft may replay the whole prefix instead. Both
        // paths must produce a matching logical fingerprint before promotion.
        n.checkpoint(false).await?;
        index = n
            .raft
            .add_learner(id, peer, false)
            .await
            .map_err(|e| retry(e.to_string()))?
            .log_id
            .index;
    } else {
        let peer = member.ok_or_else(|| Error::invalid("unknown member"))?;
        if id == n.config.node_id {
            return Err(Error::invalid("select a different node, not the leader"));
        }
        if edit.action != Action::Remove {
            if voter && edit.action == Action::Promote {
                return Err(Error::invalid("already a voter"));
            }
            let (at, hash) = compare(n, id, peer, false).await?;
            comparison = Some(at);
            fingerprint = Some(hash);
            index = at;
        }
        if edit.action == Action::Remove && !voter {
            // A failed join must be cancellable even when the learner has
            // disappeared. Drop its replication target without touching quorum.
            index = n
                .raft
                .change_membership(
                    openraft::ChangeMembers::RemoveNodes(BTreeSet::from([id])),
                    false,
                )
                .await
                .map_err(|e| retry(e.to_string()))?
                .log_id
                .index;
        } else if edit.action != Action::Verify {
            let drop = if edit.action == Action::Remove {
                Some(id)
            } else {
                voters.insert(id);
                edit.replace_id
            };
            if let Some(old) = drop
                && (old == n.config.node_id
                    || old == id && edit.action == Action::Promote
                    || !voters.remove(&old))
            {
                return Err(Error::invalid("remove an existing non-leader voter"));
            }
            if !(3..=31).contains(&voters.len()) {
                return Err(Error::invalid("a replicated cluster needs 3 to 31 voters"));
            }
            index = n
                .raft
                .change_membership(voters.clone(), false)
                .await
                .map_err(|e| retry(e.to_string()))?
                .log_id
                .index;
        }
    }
    tracing::info!(actor=%actor.id,action=?edit.action,id,index,"membership operation");
    Ok(Outcome {
        node_id: id,
        action: edit.action,
        committed_index: index,
        comparison_index: comparison,
        fingerprint,
        voters,
    })
}
pub async fn change(
    AxumState(app): AxumState<App>,
    headers: HeaderMap,
    Json(edit): Json<Edit>,
) -> Result<Json<Outcome>> {
    let n = &app.node;
    let user = auth::authenticate(&n.config, &headers).await?;
    check(n, &user, &edit)?;
    let leader = n.leader()?;
    let limit = Duration::from_secs(550);
    let outcome = if leader == n.config.node_id {
        timeout(limit, apply(n, &user, &edit))
            .await
            .map_err(|_| Error::unavailable("timed out, verify membership"))??
    } else {
        n.net
            .post::<_, Result<Outcome>>(
                leader,
                &n.peer(leader)?,
                "membership",
                &(user, edit),
                limit,
            )
            .await
            .map_err(|_| Error::unavailable("leader unreachable, verify membership"))??
    };
    Ok(Json(outcome))
}
