//! Explicit, authenticated membership changes. Provision peer endpoints in
//! node configurations, admit without a vote, then compare pinned snapshots
//! at one read index before the joint-consensus promotion.
use super::{cluster::Replica, log::err};
use crate::{
    auth::{self, Identity},
    config::Peer,
    engine::State,
    error::{Error, Result},
    server::App,
};
use axum::{Json, extract::State as AxumState, http::HeaderMap};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

pub type Pin = Option<(String, Instant, Arc<State>)>;
const QUICK: Duration = Duration::from_secs(3);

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
    *n.verification.lock() = Some((nonce, Instant::now(), s));
    true
}
pub async fn digest(n: &Replica, nonce: &str) -> io::Result<String> {
    let s = n
        .verification
        .lock()
        .take()
        .filter(|(k, _, _)| k == nonce)
        .ok_or_else(|| err("missing verification pin"))?
        .2;
    let work = n.store.work.verifying.start();
    tokio::task::spawn_blocking(move || {
        let _work = work;
        s.fingerprint()
    })
    .await
    .map_err(err)?
    .map_err(err)
}

pub(super) async fn compare(n: &Replica, id: u64, peer: &Peer) -> Result<(u64, String)> {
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
    compare_pinned(n, id, peer, state, nonce).await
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
    compare_pinned(n, id, peer, state, nonce).await.map(|_| ())
}
async fn compare_pinned(
    n: &Replica,
    id: u64,
    peer: &Peer,
    state: Arc<State>,
    nonce: String,
) -> Result<(u64, String)> {
    let index = state.index;
    let _verification = n.store.work.verifying.start();
    let (here, there) = tokio::join!(
        tokio::task::spawn_blocking(move || state.fingerprint()),
        n.net
            .post::<_, String>(id, peer, "verify-pin", &nonce, Duration::from_secs(300))
    );
    let local = here.map_err(Error::internal)??;
    let remote =
        there.map_err(|_| Error::unavailable("verification failed, repeat the comparison"))?;
    if local != remote {
        return Err(Error::new(
            "XX001",
            format!("different data at index {index}, do not promote"),
        ));
    }
    n.barrier().await?;
    Ok((index, local))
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
        let actual: Hello = n
            .net
            .post(id, &peer, "hello", &(), QUICK)
            .await
            .map_err(|_| Error::unavailable("candidate node unreachable or rejected"))?;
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
            let (at, hash) = compare(n, id, peer).await?;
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
    let user = auth::authenticate(&n.config, &headers)?;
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
