use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const DEFAULT_PORT: u16 = 18080;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Plan {
    cluster_id: String,
    base_port: u16,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Node {
    pub cluster_id: String,
    pub node_id: u8,
    pub http: SocketAddr,
    pub postgres: SocketAddr,
    pub raft: SocketAddr,
    pub admin: SocketAddr,
    pub voters: [SocketAddr; 3],
    data_dir: &'static str,
    database: &'static str,
    profile: &'static str,
}

impl Node {
    fn document(&self) -> serde_yaml_ng::Value {
        serde_yaml_ng::to_value(serde_json::json!({
            "profile": self.profile, "database": self.database,
            "network": {"http": self.http, "admin": self.admin, "postgres": self.postgres, "raft": self.raft},
            "cluster": {"cluster_id": self.cluster_id, "node_id": self.node_id, "voters": self.voters},
            "storage": {"data_dir": self.data_dir}
        })).expect("serializable node plan")
    }

    pub fn dir(&self, root: &Path) -> PathBuf {
        root.join(format!("node-{}", self.node_id))
    }
}

impl Plan {
    fn nodes(&self) -> Result<[Node; 3]> {
        ensure!(
            (1024..=u16::MAX - 23).contains(&self.base_port),
            "base port must be 1024..65512"
        );
        let addr = |i: u16, offset: u16| {
            SocketAddr::from(([127, 0, 0, 1], self.base_port + i * 10 + offset))
        };
        let voters = [0, 1, 2].map(|i| addr(i, 2));
        Ok([0, 1, 2].map(|i| Node {
            cluster_id: self.cluster_id.clone(),
            node_id: i as u8 + 1,
            http: addr(i, 0),
            postgres: addr(i, 1),
            raft: addr(i, 2),
            admin: addr(i, 3),
            voters,
            data_dir: "data",
            database: "lab",
            profile: "local-test",
        }))
    }
}

pub fn init(root: &Path, base_port: u16) -> Result<[Node; 3]> {
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let plan = Plan {
        cluster_id: format!("lab-{}-{nonce}", std::process::id()),
        base_port,
    };
    let nodes = plan.nodes()?;
    if let Some(parent) = root.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir(root).context("init requires a new directory")?;
    for n in &nodes {
        let dir = n.dir(root);
        fs::create_dir(&dir)?;
        fs::create_dir(dir.join("data"))?;
        fs::write(
            dir.join("node.yaml"),
            serde_yaml_ng::to_string(&n.document())?,
        )?;
    }
    fs::write(root.join("cluster.yaml"), serde_yaml_ng::to_string(&plan)?)?;
    Ok(nodes)
}

pub fn load(root: &Path) -> Result<[Node; 3]> {
    let plan: Plan = serde_yaml_ng::from_slice(&fs::read(root.join("cluster.yaml"))?)?;
    let nodes = plan.nodes()?;
    for n in &nodes {
        let dir = n.dir(root);
        let config: serde_yaml_ng::Value =
            serde_yaml_ng::from_slice(&fs::read(dir.join("node.yaml"))?)?;
        ensure!(
            config == n.document(),
            "unexpected config at {}",
            dir.display()
        );
        ensure!(
            dir.join("data").is_dir(),
            "missing data directory for node {}",
            n.node_id
        );
    }
    Ok(nodes)
}

pub fn check_ports(nodes: &[Node; 3]) -> Result<()> {
    let mut listeners = Vec::new();
    for n in nodes {
        for addr in [n.http, n.postgres, n.raft, n.admin] {
            listeners.push(
                TcpListener::bind(addr).with_context(|| format!("port unavailable: {addr}"))?,
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn isolated_dirs_unique_ports_and_shared_voters() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("lab");
        let nodes = init(&root, DEFAULT_PORT)?;
        let mut endpoints = HashSet::new();
        for n in &nodes {
            assert!(n.dir(&root).join("data").is_dir());
            assert_eq!(n.voters, nodes.each_ref().map(|other| other.raft));
            for addr in [n.http, n.postgres, n.raft, n.admin] {
                assert!(addr.ip().is_loopback() && endpoints.insert(addr));
            }
        }
        assert!(init(&root, 22000).is_err());
        assert_eq!(load(&root)?, nodes);
        fs::write(root.join("node-2/node.yaml"), "{}")?;
        assert!(load(&root).is_err());
        Ok(())
    }

    #[test]
    fn occupied_listener_prevents_start() -> Result<()> {
        let mut nodes = Plan {
            cluster_id: "ports".into(),
            base_port: DEFAULT_PORT,
        }
        .nodes()?;
        let blocker = TcpListener::bind("127.0.0.1:0")?;
        nodes[0].http = blocker.local_addr()?;
        let error = check_ports(&nodes).unwrap_err();
        assert!(error.to_string().contains(&nodes[0].http.to_string()));
        Ok(())
    }

    #[test]
    fn invalid_ports_leave_no_files() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("lab");
        for bad in [0, 1023, 65513, 65535] {
            assert!(init(&root, bad).is_err());
            assert!(!root.exists());
        }
        Ok(())
    }
}
