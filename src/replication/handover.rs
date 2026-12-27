//! Planned leader handover of a majority cluster, for example before
//! maintenance. New writes wait briefly and continue on the new leader.
use super::cluster::{Replica, Status};
use crate::{
    auth::Identity,
    error::{Error, Result},
};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

const QUICK: Duration = Duration::from_secs(3);
const CATCH_UP: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub cluster_id: String,
    pub expected_leader: u64,
    pub target: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub leader: u64,
    pub previous: u64,
    pub term: u64,
}

fn check(n: &Replica, id: &Identity, r: &Request) -> Result<()> {
    let c = &n.config;
    if !id.cluster_admin()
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
            "leader handover requires a majority cluster",
        ));
    }
    if r.cluster_id != c.cluster_id {
        return Err(Error::invalid("different cluster ID"));
    }
    Ok(())
}
/// Accept the request on any voter and run it on the current leader.
pub async fn request(n: &Replica, id: &Identity, r: &Request) -> Result<Outcome> {
    check(n, id, r)?;
    let leader = n.leader()?;
    if leader == n.config.node_id {
        return transfer(n, id, r).await;
    }
    let limit = QUICK * 2 + CATCH_UP * 2 + election_limit(n);
    n.net
        .post::<_, Result<Outcome>>(leader, &n.peer(leader)?, "handover", &(id, r), limit)
        .await
        .map_err(|_| Error::unavailable("leader unreachable, check the current leader"))?
}
/// The target needs one election. A failed attempt lets this node campaign.
fn election_limit(n: &Replica) -> Duration {
    Duration::from_millis(n.config.election.timeout_max_ms * 2) + Duration::from_secs(2)
}
pub async fn transfer(n: &Replica, id: &Identity, r: &Request) -> Result<Outcome> {
    check(n, id, r)?;
    let own = n.config.node_id;
    let done = |leader: u64| Outcome {
        leader,
        previous: r.expected_leader,
        term: n.metrics().current_term,
    };
    let leader = n.leader()?;
    // A repeated request after a lost response has nothing left to do.
    if leader == r.target {
        return Ok(done(leader));
    }
    if leader != own || r.expected_leader != own {
        return Err(Error::new(
            "40001",
            format!("node {leader} leads the cluster now, reload and retry"),
        ));
    }
    let _edit = n
        .membership
        .try_lock()
        .map_err(|_| Error::new("53300", "membership change in progress"))?;
    n.barrier().await?;
    if !n
        .metrics()
        .committed_membership_config
        .voter_ids()
        .any(|v| v == r.target)
    {
        return Err(Error::invalid("the new leader must be a voter"));
    }
    let peer = n.peer(r.target)?;
    let status = async || -> Result<Status> {
        n.net
            .post(r.target, &peer, "status", &(), QUICK)
            .await
            .map_err(|_| Error::unavailable("the selected voter is unreachable"))
    };
    // Catch up first. Writes only wait for the last few entries.
    let caught_up = |s: &Status, slack: u64| {
        let last = n.metrics().last_log_index.unwrap_or(0);
        s.applied_index + slack >= last && s.durable_index + slack >= last
    };
    let deadline = Instant::now() + CATCH_UP;
    while !caught_up(&status().await?, 32) {
        if Instant::now() > deadline {
            return Err(Error::unavailable("the selected voter has not caught up"));
        }
        sleep(Duration::from_millis(50)).await;
    }
    let _gate = timeout(CATCH_UP, n.proposals.write())
        .await
        .map_err(|_| Error::new("53300", "writes are still in progress, retry"))?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while !caught_up(&status().await?, 0) {
        if Instant::now() > deadline {
            return Err(Error::unavailable("the selected voter has not caught up"));
        }
        sleep(Duration::from_millis(5)).await;
    }
    n.raft
        .trigger()
        .transfer_leader(r.target)
        .await
        .map_err(Error::internal)?;
    let deadline = Instant::now() + election_limit(n);
    loop {
        let m = n.metrics();
        match m.current_leader {
            Some(leader) if leader == r.target => {
                tracing::info!(actor=%id.id, from=own, to=leader, term=m.current_term, "leader handover");
                return Ok(done(leader));
            }
            // This node can win again if the target failed.
            Some(leader) if leader != own => {
                return Err(Error::unavailable(format!(
                    "node {leader} was elected instead"
                )));
            }
            _ if Instant::now() > deadline => {
                return Err(Error::unavailable(
                    "handover not confirmed, check the current leader",
                ));
            }
            _ => sleep(Duration::from_millis(5)).await,
        }
    }
}
