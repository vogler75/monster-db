mod cases;
mod cluster;
mod plan;

use anyhow::{Result, bail, ensure};
use cluster::{Cluster, STOP};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

const HELP: &str = "mdb-cluster-test init DIR [BASE_PORT]
mdb-cluster-test up DIR SERVER
mdb-cluster-test check DIR SERVER [--prometheus]
Use a new directory for check. SERVER must implement the local test profile.";

// Keep control of child processes even if a driver blocks during a failed election.
fn clients(
    c: &mut Cluster,
    i: usize,
    f: impl FnOnce(&plan::Node) -> Result<()> + Send + 'static,
) -> Result<()> {
    let (tx, rx) = mpsc::channel();
    let node = c.nodes[i].clone();
    std::thread::spawn(move || {
        let _ = tx.send(f(&node));
    });
    let start = Instant::now();
    loop {
        c.poll()?;
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(result) => return result,
            Err(RecvTimeoutError::Disconnected) => bail!("test client stopped"),
            Err(RecvTimeoutError::Timeout) => {
                ensure!(start.elapsed() < Duration::from_secs(60), "client timeout")
            }
        }
    }
}

fn check(c: &mut Cluster, prom: bool) -> Result<()> {
    let (leader, term) = c.ready(0, 1)?;
    println!("seed and verify via leader {}", leader + 1);
    clients(c, leader, move |n| {
        cases::seed(n)?;
        cases::verify(n, "A", prom)
    })?;
    let before = c.progress(leader)?;
    ensure!(before.term == term, "leader changed during seed");
    let start = Instant::now();
    c.crash(leader)?;
    let (new, term2) = c.ready(before.commit_index, term + 1)?;
    println!("leader {} elected after {:?}", new + 1, start.elapsed());
    clients(c, new, move |n| {
        cases::verify(n, "A", prom)?;
        cases::change_site(n)?;
        cases::verify(n, "D", prom)
    })?;
    let floor = c.progress(new)?.commit_index;
    ensure!(floor > before.commit_index, "no new commit observed");
    c.restart(leader)?;
    let (current, last_term) = c.ready(floor, term2)?;
    clients(c, current, move |n| cases::verify(n, "D", prom))?;
    println!("stop both followers and check that writes are refused");
    for i in 0..3 {
        if i != current {
            c.crash(i)?;
        }
    }
    clients(c, current, cases::require_unavailable)?;
    c.crash(current)?;
    println!("restart all three nodes from existing data");
    for i in 0..3 {
        c.restart(i)?;
    }
    let (recovered, _) = c.ready(floor, last_term + 1)?;
    clients(c, recovered, move |n| cases::verify(n, "D", prom))?;
    println!("PASS SQL + Influx + failover + rejoin + quorum loss + recovery, Prometheus: {prom}");
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.is_empty() || args == ["--help"] {
        println!("{HELP}");
        return Ok(());
    }
    ensure!(args.len() >= 2, "{HELP}");
    let root = Path::new(&args[1]);
    if args[0] == "init" {
        ensure!(args.len() <= 3, "{HELP}");
        let port = args
            .get(2)
            .map(|p| p.parse())
            .transpose()?
            .unwrap_or(plan::DEFAULT_PORT);
        for n in plan::init(root, port)? {
            println!(
                "node {}: HTTP {} PostgreSQL {} Raft {} admin {}",
                n.node_id, n.http, n.postgres, n.raft, n.admin
            );
        }
        return Ok(());
    }
    let test = args[0] == "check";
    let prom = args.get(3).is_some_and(|s| s == "--prometheus");
    ensure!(
        (test || args[0] == "up") && (args.len() == 3 || test && prom && args.len() == 4),
        "{HELP}"
    );
    ctrlc::set_handler(|| STOP.store(true, Ordering::Relaxed))?;
    let mut c = Cluster::start(root, Path::new(&args[2]), test)?;
    if test {
        return check(&mut c, prom);
    }
    let (leader, term) = c.ready(0, 1)?;
    println!(
        "ready: leader {}, term {term}. Ctrl+C stops the three test processes.",
        leader + 1
    );
    while !STOP.load(Ordering::Relaxed) {
        c.poll()?;
        std::thread::sleep(Duration::from_millis(200));
    }
    Ok(())
}
