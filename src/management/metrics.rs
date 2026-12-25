use super::{Error, Identity, J, Replica, Result, int, json, remote, str_field, uint};
use crate::{
    sql::session::Backend,
    value::{self, parse_time, timestamp},
};
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::time::{MissedTickBehavior, interval};
pub const MAX_SAMPLES: usize = 1440;
const HISTORY: usize = 7200;

#[derive(Default)]
pub struct Monitor {
    active: AtomicUsize,
    durations: Mutex<VecDeque<f64>>,
    history: Mutex<VecDeque<(i64, J)>>,
}
impl Monitor {
    pub fn measure(self: &Arc<Self>) -> Timer {
        self.active.fetch_add(1, Ordering::Relaxed);
        Timer {
            monitor: self.clone(),
            start: Instant::now(),
        }
    }
}
pub struct Timer {
    monitor: Arc<Monitor>,
    start: Instant,
}
impl Drop for Timer {
    fn drop(&mut self) {
        self.monitor.active.fetch_sub(1, Ordering::Relaxed);
        let mut d = self.monitor.durations.lock();
        if d.len() >= 1024 {
            d.pop_front();
        }
        d.push_back(self.start.elapsed().as_secs_f64() * 1000.);
    }
}
fn p95(samples: &Mutex<VecDeque<f64>>) -> Option<f64> {
    let mut list = samples.lock().iter().copied().collect::<Vec<_>>();
    list.sort_unstable_by(f64::total_cmp);
    list.get((list.len() * 95).div_ceil(100).saturating_sub(1))
        .copied()
}
fn process_memory() -> Option<u64> {
    let mut system = System::new();
    let pid = sysinfo::get_current_pid().ok()?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    Some(system.process(pid)?.memory())
}
fn free_bytes(dir: &Path) -> Option<u64> {
    let absolute = std::path::absolute(dir).ok()?;
    let disks = sysinfo::Disks::new_with_refreshed_list();
    disks
        .list()
        .iter()
        .filter(|d| absolute.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().components().count())
        .map(|d| d.available_space())
}
pub async fn monitor(n: Replica) -> std::io::Result<()> {
    let mut timer = interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut previous = (Instant::now(), 0);
    let mut free = None;
    let mut refresh = 0;
    loop {
        timer.tick().await;
        let points = n.store.points.load(Ordering::Relaxed);
        let per_second =
            (points - previous.1) as f64 / previous.0.elapsed().as_secs_f64().max(0.001);
        previous = (Instant::now(), points);
        let disk = &n.store.disk;
        let dir = disk.dir.clone();
        let sys = tokio::task::spawn_blocking(move || {
            let free = if refresh == 0 { free_bytes(&dir) } else { free };
            (
                process_memory(),
                free,
                std::fs::metadata(dir.join("raft.redb"))
                    .ok()
                    .map(|m| m.len()),
            )
        })
        .await
        .map_err(std::io::Error::other)?;
        free = sys.1;
        refresh = (refresh + 1) % 15;
        let bytes = n
            .store
            .state
            .load()
            .databases
            .values()
            .flat_map(|d| d.tables.values())
            .map(|t| t.bytes())
            .sum::<u64>();
        let m = &n.monitor;
        let time = value::now();
        let sample = json!({
            "time":timestamp(time),"pointsPerSecond":per_second,"queryP95Ms":p95(&m.durations),"logFlushP95Ms":p95(&disk.latency),
            "parquetBytes":bytes.to_string(),"logBytes":sys.2.map(|x|x.to_string()),
            "freeBytes":free.map(|x|x.to_string()),"memoryBytes":sys.0.map(|x|x.to_string()),"activeQueries":m.active.load(Ordering::Relaxed)
        });
        let mut h = m.history.lock();
        if h.len() >= HISTORY {
            h.pop_front();
        }
        h.push_back((time, sample))
    }
}
pub fn local(n: &Replica) -> J {
    let s = n.status();
    let role = match s.role.as_str() {
        "LEADER" | "FOLLOWER" | "CANDIDATE" | "LEARNER" => s.role.as_str(),
        _ => "UNKNOWN",
    };
    json!({
        "id":s.node_id.to_string(),"role":role,"voter":s.voters.contains(&s.node_id),
        "health":if s.ready{"HEALTHY"}else{"DEGRADED"},"lastSeenAt":timestamp(value::now()),"version":env!("CARGO_PKG_VERSION"),"ready":s.ready,
        "durableIndex":s.durable_index.to_string(),"commitIndex":s.commit_index.to_string(),"appliedIndex":s.applied_index.to_string(),
        "checkpointIndex":s.checkpoint_index.to_string(),
        "snapshot":(s.snapshot_total>0 && s.snapshot_index>s.applied_index).then(||json!({
            "lastIncludedIndex":s.snapshot_index.to_string(),"transferredBytes":s.snapshot_bytes.to_string(),"totalBytes":s.snapshot_total.to_string()
        })),
        "latest":n.monitor.history.lock().back().map(|(_,v)|v.clone())
    })
}
pub fn members(n: &Replica) -> Vec<u64> {
    let members = n
        .metrics()
        .membership_config
        .nodes()
        .map(|(&id, _)| id)
        .collect::<Vec<_>>();
    if members.is_empty() {
        vec![n.config.node_id]
    } else {
        members
    }
}
pub async fn cluster(n: &Replica, id: &Identity) -> Result<J> {
    let s = n.status();
    let ids = members(n);
    let peers=futures::future::join_all(ids.iter().map(|&target|async move{
        if target==n.config.node_id{local(n)}
        else{remote(n,target,id,"localNode",&J::Null).await.unwrap_or_else(|_|json!({
            "id":target.to_string(),"role":"UNKNOWN","voter":n.status().voters.contains(&target),"health":"UNREACHABLE"
        }))}
    }));
    let (nodes, barrier) = tokio::join!(peers, n.read());
    let latest = n.status();
    let current = barrier.is_ok()
        && latest.leader_id.is_some()
        && latest.term == s.term
        && s.leader_id == latest.leader_id;
    let quorum = if current {
        "AVAILABLE"
    } else if latest.leader_id.is_none() && !latest.isolated {
        "UNKNOWN"
    } else {
        "UNAVAILABLE"
    };
    Ok(json!({
        "id":s.cluster_id,"observedAt":timestamp(value::now()),"leaderId":s.leader_id.filter(|_|current).map(|id|id.to_string()),
        "term":latest.term.to_string(),"quorum":quorum,"requiredDurableCopies":if n.config.single(){1}else{(s.voters.len()/2+1).max(2)},"nodes":nodes
    }))
}
pub fn local_history(n: &Replica, args: &J) -> Result<J> {
    let start = parse_time(str_field(args, "from")?)?;
    let end = parse_time(str_field(args, "to")?)?;
    let step = int(args, "stepSeconds", 0)?;
    if !(1..=86400).contains(&step) || end < start {
        return Err(Error::invalid("invalid metrics interval"));
    }
    let step = (step as i128) * 1_000_000_000;
    if (i128::from(end) - i128::from(start)) / step >= MAX_SAMPLES as i128 {
        return Err(Error::limit("too many metric samples"));
    }
    let mut data = std::collections::BTreeMap::new();
    for (time, sample) in n
        .monitor
        .history
        .lock()
        .iter()
        .filter(|(t, _)| *t >= start && *t <= end)
    {
        data.insert(
            (i128::from(*time) - i128::from(start)) / step,
            sample.clone(),
        );
    }
    Ok(J::Array(data.into_values().collect()))
}
pub async fn history(n: &Replica, id: &Identity, args: &J) -> Result<J> {
    let node = uint(args, "nodeId")?;
    if node == n.config.node_id {
        return local_history(n, args);
    }
    if !members(n).contains(&node) {
        return Err(Error::invalid("unknown node"));
    }
    remote(n, node, id, "metrics", args).await
}
