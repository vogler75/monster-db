use super::{Error, Identity, J, Replica, Result, int, json, remote, str_field, uint};
use crate::{
    activity::TagBuild,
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
#[derive(Clone, Copy)]
struct ProcessSample {
    memory: u64,
    cpu: Duration,
    when: Instant,
}
impl ProcessSample {
    fn cores_since(self, earlier: Self) -> Option<f64> {
        let elapsed = self.when.checked_duration_since(earlier.when)?;
        let busy = self.cpu.checked_sub(earlier.cpu)?;
        (!elapsed.is_zero()).then(|| busy.as_secs_f64() / elapsed.as_secs_f64())
    }
}
fn process_sample(system: &mut System) -> Option<ProcessSample> {
    let pid = sysinfo::get_current_pid().ok()?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory().with_cpu(),
    );
    let process = system.process(pid)?;
    Some(ProcessSample {
        memory: process.memory(),
        cpu: Duration::from_millis(process.accumulated_cpu_time()),
        when: Instant::now(),
    })
}
pub(crate) fn free_bytes(dir: &Path) -> Option<u64> {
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
    // Measure process CPU time over the actual interval. On Windows the
    // initial percentage reported by sysinfo may span the host's uptime.
    let mut system = System::new();
    let mut previous_process = None;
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
        let (next_system, process, available, log_size) = tokio::task::spawn_blocking(move || {
            let free = if refresh == 0 { free_bytes(&dir) } else { free };
            let process = process_sample(&mut system);
            (
                system,
                process,
                free,
                std::fs::metadata(dir.join("raft.redb"))
                    .ok()
                    .map(|m| m.len()),
            )
        })
        .await
        .map_err(std::io::Error::other)?;
        system = next_system;
        let cpu = process
            .zip(previous_process)
            .and_then(|(p, earlier)| p.cores_since(earlier));
        previous_process = process;
        free = available;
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
        let index = n.store.state.load().index_size();
        let tables = n.store.state.load().table_memory();
        let table_limit = Some(disk.table_limit).filter(|n| *n < usize::MAX);
        let m = &n.monitor;
        let time = value::now();
        let sample = json!({
            "time":timestamp(time),"pointsPerSecond":per_second,"queryP95Ms":p95(&m.durations),"logFlushP95Ms":p95(&disk.latency),
            "parquetBytes":bytes.to_string(),"logBytes":log_size.map(|x|x.to_string()),"cpuCores":cpu,
            "freeBytes":free.map(|x|x.to_string()),"memoryBytes":process.map(|x|x.memory.to_string()),"activeQueries":m.active.load(Ordering::Relaxed),
            "indexBytes":index.to_string(),"indexLimitBytes":disk.index_limit.to_string(),
            "tableKeyBytes":tables.to_string(),"tableKeyLimitBytes":table_limit.map(|n|n.to_string())
        });
        let mut h = m.history.lock();
        if h.len() >= HISTORY {
            h.pop_front();
        }
        h.push_back((time, sample))
    }
}
fn tag_build(b: &TagBuild, id: &Identity) -> J {
    let visible = id.can_read() && id.visible(&b.database);
    json!({
        "database":visible.then_some(&b.database),
        "table":visible.then_some(&b.table),
        "startedAt":timestamp(b.started),
        "completedSegments":b.done,
        "totalSegments":b.segments
    })
}
fn tag_progress(n: &Replica, id: &Identity) -> J {
    let mut total = 0;
    let mut ready = 0;
    let mut skipped = 0;
    let state = n.store.state.load();
    for table in state
        .databases
        .values()
        .flat_map(|db| db.tables.values())
        .filter(|t| !t.runs.is_empty())
    {
        total += 1;
        match table.directory.get() {
            Some(Some(_)) => ready += 1,
            Some(None) => skipped += 1,
            None => (),
        }
    }
    let current = n.store.work.tags.lock().as_ref().map(|b| tag_build(b, id));
    json!({"totalTables":total,"readyTables":ready,"skippedTables":skipped,"current":current})
}

pub fn local(n: &Replica, id: &Identity) -> J {
    let s = n.status();
    let work = &n.store.work;
    let tasks = [
        (&work.verifying, "VERIFY_REPLICA"),
        (&work.checkpoint, "CHECKPOINT"),
        (&work.compaction, "COMPACTION"),
        (&work.install, "INSTALL_SNAPSHOT"),
        (&work.checking_files, "CHECK_FILE"),
    ]
    .into_iter()
    .filter_map(|(task, name)| task.active().then_some(name))
    .collect::<Vec<_>>();
    let role = match s.role.as_str() {
        "LEADER" | "FOLLOWER" | "CANDIDATE" | "LEARNER" => s.role.as_str(),
        _ => "UNKNOWN",
    };
    // Private observation field. A writer can be applying a committed batch
    // (ready=false) without losing its vote, admission or leadership.
    let pair_writer = n.config.pair()
        && role == "LEADER"
        && s.applied_index > 0
        && n.allow_write().is_ok()
        && n.leader().ok() == Some(s.node_id);
    json!({
        "id":s.node_id.to_string(),"role":role,"voter":s.voters.contains(&s.node_id),
        "pairWriter":pair_writer,
        "health":if s.ready{"HEALTHY"}else{"DEGRADED"},"lastSeenAt":timestamp(value::now()),"version":env!("CARGO_PKG_VERSION"),"ready":s.ready,
        "durableIndex":s.durable_index.to_string(),"commitIndex":s.commit_index.to_string(),"appliedIndex":s.applied_index.to_string(),
        "checkpointIndex":s.checkpoint_index.to_string(),
        "snapshot":(s.snapshot_total>0 && s.snapshot_index>s.applied_index).then(||json!({
            "lastIncludedIndex":s.snapshot_index.to_string(),"transferredBytes":s.snapshot_bytes.to_string(),"totalBytes":s.snapshot_total.to_string()
        })),
        "tagIndexes":tag_progress(n,id),
        "backgroundTasks":tasks,
        "logicalCpus":std::thread::available_parallelism().ok().map(|n|n.get()),
        "latest":n.monitor.history.lock().back().map(|(_,v)|v.clone())
    })
}
pub fn members(n: &Replica) -> Vec<u64> {
    if n.config.pair() || n.config.dual() {
        return vec![1, 2];
    }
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
    let peers = futures::future::join_all(ids.iter().map(|&target| async move {
        if target == n.config.node_id {
            return local(n, id);
        }
        remote(n, target, id, "localNode", &J::Null)
            .await
            .unwrap_or_else(|_| {
                let status = n.status();
                let version = status.incompatible_peers.get(&target);
                json!({
                    "id":target.to_string(),"role":"UNKNOWN",
                    "voter":status.voters.contains(&target),
                    "health":if version.is_some(){"INCOMPATIBLE"}else{"UNREACHABLE"},
                    "version":version
                })
            })
    }));
    let (nodes, barrier) = tokio::join!(peers, n.read());
    let latest = n.status();
    // A passive can read its own snapshot even after the active vanishes.
    // Never infer a live writer from that local read alone.
    let leader_seen = nodes.iter().any(|peer| {
        peer["pairWriter"] == true
            && peer["id"].as_str().and_then(|v| v.parse().ok()) == s.leader_id
    });
    let current = barrier.is_ok()
        && latest.leader_id.is_some()
        && latest.term == s.term
        && s.leader_id == latest.leader_id
        && (!n.config.pair() || leader_seen);
    let quorum = if current {
        "AVAILABLE"
    } else if latest.leader_id.is_none() && !latest.isolated {
        "UNKNOWN"
    } else {
        "UNAVAILABLE"
    };
    Ok(json!({
        "id":s.cluster_id,"observedAt":timestamp(value::now()),"leaderId":s.leader_id.filter(|_|current).map(|id|id.to_string()),
        "term":latest.term.to_string(),"quorum":quorum,"requiredDurableCopies":if n.config.single() || n.config.active_active.as_ref().is_some_and(|p| !p.require_two_copies) || n.pair.as_ref().is_some_and(|p|p.single_copy(s.node_id)){1}else{(s.voters.len()/2+1).max(2)},"nodes":nodes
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Access;

    #[test]
    fn process_time_yields_busy_cores_even_when_ticks_are_delayed() {
        let start = ProcessSample {
            memory: 0,
            cpu: Duration::from_secs(10),
            when: Instant::now(),
        };
        let end = ProcessSample {
            cpu: start.cpu + Duration::from_secs(3),
            when: start.when + Duration::from_secs(2),
            ..start
        };
        assert_eq!(end.cores_since(start), Some(1.5));
        assert_eq!(start.cores_since(start), None);
        assert_eq!(
            ProcessSample {
                cpu: Duration::ZERO,
                ..end
            }
            .cores_since(start),
            None
        );
    }

    #[test]
    fn progress_hides_names_without_database_read_access() {
        let job = TagBuild {
            database: "scada".into(),
            table: "sensor".into(),
            started: 0,
            segments: 12,
            done: 3,
        };
        for (role, db, visible) in [
            (Access::Monitor, "scada", false),
            (Access::Reader, "other", false),
            (Access::Reader, "scada", true),
        ] {
            let id = Identity {
                id: "operator".into(),
                role,
                databases: vec![db.into()],
            };
            let view = tag_build(&job, &id);
            assert_eq!(view["table"].as_str(), visible.then_some("sensor"));
            assert_eq!(view["database"].as_str(), visible.then_some("scada"));
            assert_eq!(view["completedSegments"], 3);
            assert_eq!(view["totalSegments"], 12);
        }
    }
}
