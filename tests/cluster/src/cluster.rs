use crate::plan::{self, Node};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub static STOP: AtomicBool = AtomicBool::new(false);

#[derive(Debug, Deserialize)]
pub struct Status {
    cluster_id: String,
    node_id: u8,
    leader_id: u8,
    pub term: u64,
    pub commit_index: u64,
    applied_index: u64,
    voters: Vec<u8>,
    ready: bool,
}

pub fn http(timeout: Duration) -> ureq::Agent {
    ureq::Agent::config_builder()
        .max_redirects(0)
        .proxy(None)
        .timeout_global(Some(timeout))
        .build()
        .into()
}

fn status(agent: &ureq::Agent, node: &Node) -> Result<Status> {
    let mut res = agent
        .get(format!("http://{}/cluster/status", node.admin))
        .call()?;
    ensure!(res.status().as_u16() == 200, "unexpected status response");
    let state: Status = serde_json::from_str(&res.body_mut().read_to_string()?)?;
    ensure!(
        state.cluster_id == node.cluster_id && state.node_id == node.node_id,
        "wrong cluster or node"
    );
    Ok(state)
}

// A healthy test topology requires agreement from every process we expect to be running.
fn agreement(reports: &[Status], floor: u64, min_term: u64) -> Result<(usize, u64)> {
    ensure!(reports.len() >= 2, "no quorum");
    let id = reports[0].leader_id;
    let term = reports[0].term;
    ensure!(
        (1..=3).contains(&id) && term >= min_term,
        "election pending"
    );
    let mut seen = [false; 3];
    for s in reports {
        ensure!(
            (1..=3).contains(&s.node_id) && !seen[s.node_id as usize - 1],
            "duplicate or invalid identity"
        );
        seen[s.node_id as usize - 1] = true;
        ensure!(
            s.ready
                && s.leader_id == id
                && s.term == term
                && s.cluster_id == reports[0].cluster_id
                && s.voters == [1, 2, 3]
                && s.applied_index >= floor
                && s.applied_index <= s.commit_index,
            "not converged: {s:?}"
        );
    }
    ensure!(seen[id as usize - 1], "reported leader offline");
    Ok((id as usize - 1, term))
}

struct Managed(Child);
impl Drop for Managed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// A CI runner discards the lab, so the error itself must show why a server stopped.
fn log_tail(path: &Path) -> String {
    match fs::read(path) {
        Ok(bytes) => {
            let text = String::from_utf8_lossy(&bytes);
            let lines: Vec<_> = text.lines().collect();
            lines[lines.len().saturating_sub(40)..].join("\n")
        }
        Err(e) => format!("cannot read log: {e}"),
    }
}

pub struct Cluster {
    root: PathBuf,
    server: PathBuf,
    pub nodes: [Node; 3],
    children: [Option<Managed>; 3],
    agent: ureq::Agent,
    _lock: File,
}

impl Cluster {
    pub fn start(root: &Path, server: &Path, fresh_only: bool) -> Result<Self> {
        let server = server
            .canonicalize()
            .context("missing MonsterDB server executable")?;
        ensure!(server.is_file(), "server must be a file");
        let nodes = plan::load(root)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("runner.lock"))?;
        lock.try_lock()
            .context("another runner owns this directory")?;
        plan::check_ports(&nodes)?;
        let marker = root.join("started");
        let fresh = !marker.try_exists()?;
        ensure!(
            fresh || !fresh_only,
            "check requires a fresh lab to avoid overwriting data"
        );
        for n in &nodes {
            let empty = fs::read_dir(n.dir(root).join("data"))?.next().is_none();
            ensure!(
                empty == fresh,
                "inconsistent bootstrap state, inspect node {} before restarting",
                n.node_id
            );
        }
        let mut cluster = Self {
            root: root.to_owned(),
            server,
            nodes,
            children: [None, None, None],
            agent: http(Duration::from_secs(1)),
            _lock: lock,
        };
        // Claim initialization exactly once, even if a partial launch fails.
        if fresh {
            File::create_new(marker)?.sync_all()?;
        }
        for i in [1, 2, 0] {
            cluster.spawn(i, fresh && i == 0)?;
        }
        Ok(cluster)
    }

    fn spawn(&mut self, i: usize, bootstrap: bool) -> Result<()> {
        ensure!(self.children[i].is_none(), "node already running");
        let dir = self.nodes[i].dir(&self.root);
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("server.log"))?;
        let mut cmd = Command::new(&self.server);
        cmd.current_dir(&dir)
            .args(["serve", "--config", "node.yaml"])
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        if bootstrap {
            cmd.arg("--bootstrap");
        }
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW
        }
        let child = cmd
            .spawn()
            .with_context(|| format!("start node {}", i + 1))?;
        println!(
            "node {} pid {} http {} sql {}",
            i + 1,
            child.id(),
            self.nodes[i].http,
            self.nodes[i].postgres
        );
        self.children[i] = Some(Managed(child));
        Ok(())
    }

    pub fn crash(&mut self, i: usize) -> Result<()> {
        let mut handle = self.children[i].take().context("node not running")?;
        handle.0.kill()?;
        handle.0.wait()?;
        Ok(())
    }

    pub fn restart(&mut self, i: usize) -> Result<()> {
        ensure!(
            fs::read_dir(self.nodes[i].dir(&self.root).join("data"))?
                .next()
                .is_some(),
            "lost node data"
        );
        self.spawn(i, false)
    }

    pub fn poll(&mut self) -> Result<()> {
        ensure!(!STOP.load(Ordering::Relaxed), "interrupted");
        for (i, p) in self.children.iter_mut().enumerate() {
            if let Some(p) = p
                && let Some(code) = p.0.try_wait()?
            {
                let path = self.nodes[i].dir(&self.root).join("server.log");
                bail!(
                    "node {} exited ({code}), end of {}:\n{}",
                    i + 1,
                    path.display(),
                    log_tail(&path)
                );
            }
        }
        Ok(())
    }

    pub fn progress(&self, i: usize) -> Result<Status> {
        status(&self.agent, &self.nodes[i])
    }

    pub fn ready(&mut self, floor: u64, min_term: u64) -> Result<(usize, u64)> {
        let start = Instant::now();
        loop {
            self.poll()?;
            let states = self
                .children
                .iter()
                .enumerate()
                .filter(|(_, p)| p.is_some())
                .map(|(i, _)| self.progress(i))
                .collect::<Result<Vec<_>>>();
            match states.and_then(|reports| agreement(&reports, floor, min_term)) {
                Ok(pair) => return Ok(pair),
                Err(e) if start.elapsed() > Duration::from_secs(30) => {
                    return Err(e.context("cluster readiness timed out"));
                }
                Err(_) => std::thread::sleep(Duration::from_millis(150)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    #[test]
    fn status_must_match_local_configuration() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let [mut n, _, _] = plan::init(&temp.path().join("lab"), plan::DEFAULT_PORT)?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        n.admin = listener.local_addr()?;
        let id = n.cluster_id.clone();
        let server = std::thread::spawn(move || {
            for cluster in [id, "foreign".to_owned()] {
                let (mut socket, _) = listener.accept().unwrap();
                let mut lines = BufReader::new(&socket).lines();
                assert_eq!(
                    lines.next().unwrap().unwrap(),
                    "GET /cluster/status HTTP/1.1"
                );
                for header in lines {
                    if header.unwrap().is_empty() {
                        break;
                    }
                }
                let body = serde_json::json!({"cluster_id":cluster, "node_id":1, "leader_id":2,
                    "term":4,"commit_index":19,"applied_index":18,"voters":[1,2,3],"ready":true});
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.to_string().len()
                )
                .unwrap();
            }
        });
        let agent = http(Duration::from_secs(2));
        assert_eq!(status(&agent, &n)?.commit_index, 19);
        assert!(
            status(&agent, &n)
                .unwrap_err()
                .to_string()
                .contains("wrong cluster")
        );
        server.join().unwrap();
        Ok(())
    }

    fn report(n: u8, leader: u8) -> Status {
        Status {
            cluster_id: "lab".into(),
            node_id: n,
            leader_id: leader,
            term: 3,
            commit_index: 11,
            applied_index: 10,
            voters: vec![1, 2, 3],
            ready: true,
        }
    }

    #[test]
    fn election_requires_matching_live_members() {
        assert_eq!(
            agreement(&[report(1, 2), report(2, 2), report(3, 2)], 10, 3).unwrap(),
            (1, 3)
        );
        assert_eq!(
            agreement(&[report(2, 3), report(3, 3)], 10, 3).unwrap(),
            (2, 3)
        );
        assert!(agreement(&[report(1, 1)], 0, 0).is_err());
        assert!(agreement(&[report(1, 1), report(2, 2)], 0, 0).is_err());
        assert!(agreement(&[report(1, 1), report(1, 1)], 0, 0).is_err());
        assert!(agreement(&[report(2, 1), report(3, 1)], 0, 0).is_err());
        assert!(agreement(&[report(2, 2), report(3, 2)], 0, 4).is_err());
        let mut foreign = report(2, 1);
        foreign.cluster_id = "other".into();
        assert!(agreement(&[report(1, 1), foreign], 0, 0).is_err());
    }

    #[test]
    fn log_tail_keeps_the_last_lines() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("server.log");
        assert!(log_tail(&path).starts_with("cannot read log"));
        fs::write(&path, "first\nlast\n")?;
        assert_eq!(log_tail(&path), "first\nlast");
        let lines: Vec<_> = (1..=50).map(|n| n.to_string()).collect();
        fs::write(&path, lines.join("\n"))?;
        assert_eq!(log_tail(&path), lines[10..].join("\n"));
        Ok(())
    }

    #[test]
    fn rejoin_waits_for_apply() {
        let mut states = [report(1, 1), report(2, 1), report(3, 1)];
        states[2].applied_index = 9;
        assert!(agreement(&states, 10, 3).is_err());
        states[2].applied_index = 10;
        assert!(agreement(&states, 10, 3).is_ok());
    }
}
