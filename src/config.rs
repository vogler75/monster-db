use crate::{
    error::{Error, Result},
    schema::validate_name,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Peer {
    pub raft: SocketAddr,
    pub admin: SocketAddr,
    pub http: SocketAddr,
    pub postgres: SocketAddr,
}
impl Peer {
    pub fn from_raft(raft: SocketAddr) -> Result<Self> {
        let base = raft.port();
        if !(3..=65534).contains(&base) {
            return Err(Error::invalid("invalid base port"));
        }
        Ok(Self {
            raft,
            http: SocketAddr::new(raft.ip(), base - 2),
            postgres: SocketAddr::new(raft.ip(), base - 1),
            admin: SocketAddr::new(raft.ip(), base + 1),
        })
    }
    pub fn addresses(&self) -> [SocketAddr; 4] {
        [self.http, self.postgres, self.raft, self.admin]
    }
}
impl std::fmt::Display for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.raft.fmt(f)
    }
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    pub ca: PathBuf,
    pub peer_certificate: PathBuf,
    pub peer_key: PathBuf,
    pub peer_ca: PathBuf,
    /// SHA-256 digests of the DER leaf certificates, keyed by node ID.
    pub peer_fingerprints: BTreeMap<u64, String>,
}
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Access {
    Monitor,
    Reader,
    Writer,
    Admin,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    pub id: String,
    pub token_hash: String,
    pub role: Access,
    #[serde(default)]
    pub databases: Vec<String>,
}
/// Explicit opt-in for passwordless reads from one private IPv4 /24 in a test lab.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LanReader {
    pub address: std::net::Ipv4Addr,
    pub database: String,
}
impl LanReader {
    pub fn allows(&self, ip: IpAddr) -> bool {
        matches!(ip, IpAddr::V4(v) if v.is_private() && v.octets()[..3] == self.address.octets()[..3])
    }
}
#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Graphql {
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

impl Graphql {
    pub fn allows(&self, origin: &str) -> bool {
        self.allowed_origins
            .iter()
            .any(|entry| entry == "*" || entry == origin)
    }

    fn validate(&self) -> Result<()> {
        for origin in &self.allowed_origins {
            if origin == "*" && self.allowed_origins.len() == 1 || origin == "null" {
                continue;
            }
            let valid = origin.split_once("://").is_some_and(|(scheme, host)| {
                !host.contains(['*', '@', '/', '?', '#', ','])
                    && host.parse::<axum::http::uri::Authority>().is_ok_and(|a| {
                        !a.host().is_empty()
                            && (!host[a.host().len()..].contains(':') || a.port_u16().is_some())
                    })
                    && scheme.parse::<axum::http::uri::Scheme>().is_ok()
            });
            if !valid {
                return Err(Error::invalid(
                    "graphql.allowed_origins expects exact scheme://host[:port] origins, null as a string, or a single *",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub graphql: Graphql,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lan_reader: Option<LanReader>,
    /// Overrides only the three client listener IPs, never Raft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind_address: Option<IpAddr>,
    /// Client IP published in peer records. Ports come from the endpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise_address: Option<IpAddr>,
    pub cluster_id: String,
    pub node_id: u64,
    pub http: SocketAddr,
    pub postgres: SocketAddr,
    pub raft: SocketAddr,
    pub admin: SocketAddr,
    pub voters: Vec<SocketAddr>,
    pub data_dir: PathBuf,
    pub database: String,
    pub profile: String,
    #[serde(default)]
    pub peers: BTreeMap<u64, Peer>,
    #[serde(default)]
    pub tls: Option<Tls>,
    #[serde(default)]
    pub accounts: Vec<Account>,
    #[serde(default = "checkpoint_interval")]
    pub checkpoint_interval: u64,
    #[serde(default = "retention")]
    pub retained_logs: u64,
    #[serde(default = "checkpoint_seconds")]
    pub checkpoint_seconds: u64,
    /// Combined per-node budget for outgoing Parquet snapshot data.
    #[serde(default = "snapshot_rate")]
    pub snapshot_bytes_per_second: u64,
    #[serde(default = "scrub_seconds")]
    pub scrub_seconds: u64,
    #[serde(default)]
    pub test_controls: bool,
}
fn snapshot_rate() -> u64 {
    32 << 20
}
fn scrub_seconds() -> u64 {
    86_400
}
fn checkpoint_interval() -> u64 {
    2048
}
fn retention() -> u64 {
    512
}
fn checkpoint_seconds() -> u64 {
    30
}
impl Config {
    /// Initialize only fresh local labs. This path never initializes Raft,
    /// reuses a data directory or generates external credentials.
    pub fn init_local(dir: &Path, database: &str, port: u16) -> anyhow::Result<Self> {
        use std::{fs, io::Write, net::Ipv4Addr};
        if !(1..=65532).contains(&port) {
            anyhow::bail!("base port must leave room for all four listeners");
        }
        let p = Peer::from_raft((Ipv4Addr::LOCALHOST, port + 2).into())?;
        let template = serde_json::json!({
            "profile": "standalone",
            "cluster_id": format!("local-{}", uuid::Uuid::new_v4()),
            "node_id": 1,
            "database": database,
            "data_dir": "data",
            "http": p.http,
            "postgres": p.postgres,
            "raft": p.raft,
            "admin": p.admin,
            "voters": [p.raft]
        });
        let cfg: Self = serde_json::from_value(template.clone())?;
        cfg.validate()?;
        fs::create_dir(dir)?;
        let mut file = fs::File::create_new(dir.join("node.json"))?;
        serde_json::to_writer_pretty(&file, &template)?;
        writeln!(file)?;
        file.sync_all()?;
        Ok(cfg)
    }

    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let mut cfg: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        if cfg.data_dir.is_relative() {
            cfg.data_dir = path.parent().unwrap_or(Path::new(".")).join(&cfg.data_dir)
        }
        if let Some(t) = &mut cfg.tls {
            for p in [
                &mut t.certificate,
                &mut t.private_key,
                &mut t.ca,
                &mut t.peer_certificate,
                &mut t.peer_key,
                &mut t.peer_ca,
            ] {
                if p.is_relative() {
                    *p = path.parent().unwrap_or(Path::new(".")).join(&*p)
                }
            }
        }
        cfg.validate()?;
        Ok(cfg)
    }
    pub fn local(&self) -> bool {
        matches!(
            self.profile.as_str(),
            "local-test" | "standalone" | "lan-read-test"
        )
    }
    pub fn single(&self) -> bool {
        self.profile == "standalone" || self.profile == "secure-standalone"
    }
    fn endpoints(&self, ip: Option<IpAddr>) -> Peer {
        let mut p = Peer {
            raft: self.raft,
            postgres: self.postgres,
            http: self.http,
            admin: self.admin,
        };
        if let Some(ip) = ip {
            p.http.set_ip(ip);
            p.postgres.set_ip(ip);
            p.admin.set_ip(ip);
        }
        p
    }
    pub fn listeners(&self) -> Peer {
        self.endpoints(self.bind_address)
    }
    pub fn peer(&self) -> Peer {
        self.endpoints(self.advertise_address)
    }
    pub fn member(&self, id: u64) -> Result<Peer> {
        if let Some(p) = self.peers.get(&id) {
            return Ok(p.clone());
        }
        let a = id
            .checked_sub(1)
            .and_then(|i| self.voters.get(i as usize))
            .ok_or_else(|| Error::invalid("unknown initial voter"))?;
        Peer::from_raft(*a)
    }
    pub fn initial(&self) -> Result<BTreeMap<u64, Peer>> {
        (1..=self.voters.len() as u64)
            .map(|id| Ok((id, self.member(id)?)))
            .collect()
    }
    pub fn validate(&self) -> Result<()> {
        self.graphql.validate()?;
        if self.profile != "standalone"
            && (self.profile == "lan-read-test") != self.lan_reader.is_some()
        {
            return Err(Error::invalid(
                "lan-read-test requires an explicit lan_reader",
            ));
        }
        if let Some(lan) = &self.lan_reader {
            validate_name(&lan.database)?;
            if !lan.address.is_private() || self.test_controls || self.bind_address.is_some() {
                return Err(Error::invalid(
                    "LAN reads require a private IPv4 address and scoped data listeners",
                ));
            }
        }
        let listeners = self.listeners().addresses();
        for (i, addr) in listeners.iter().enumerate() {
            let lan_data = self.lan_reader.is_some()
                && (*addr == self.http
                    || *addr == self.postgres
                    || (self.profile == "standalone" && *addr == self.admin))
                && addr.ip() == IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED);
            if self.local() && !addr.ip().is_loopback() && !lan_data {
                return Err(Error::invalid("local profiles require loopback listeners"));
            }
            if listeners[..i].iter().any(|other| {
                other.port() == addr.port()
                    && (other.ip() == addr.ip()
                        || other.ip().is_unspecified()
                        || addr.ip().is_unspecified())
            }) {
                return Err(Error::invalid("overlapping listener addresses"));
            }
        }
        validate_name(&self.database)?;
        if self.cluster_id.is_empty()
            || self.cluster_id.len() > 128
            || !self
                .cluster_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
            || self.node_id == 0
        {
            return Err(Error::invalid("invalid cluster or node identity"));
        }
        if self.single() {
            if self.node_id != 1 || self.voters.len() != 1 {
                return Err(Error::invalid(
                    "standalone mode requires one local node with ID 1",
                ));
            }
        } else if self.voters.len() < 3 || self.voters.len() > 31 {
            return Err(Error::invalid(
                "a replicated cluster needs 3 to 31 initial voters",
            ));
        }
        if self.local() {
            if self.tls.is_some() || !self.accounts.is_empty() {
                return Err(Error::invalid(
                    "use the secure profile with TLS and accounts",
                ));
            }
        } else if !matches!(self.profile.as_str(), "secure" | "secure-standalone")
            || self.tls.is_none()
            || self.accounts.is_empty()
            || self.test_controls
        {
            return Err(Error::invalid(
                "external listeners require the secure profile, TLS and accounts without test controls",
            ));
        }
        if self.test_controls && !cfg!(feature = "test-controls") {
            return Err(Error::invalid("test controls require a test build"));
        }
        if !(262_144..=1_073_741_824).contains(&self.snapshot_bytes_per_second) {
            return Err(Error::invalid(
                "snapshot_bytes_per_second must be between 256 KiB/s and 1 GiB/s",
            ));
        }
        if !(1..=604_800).contains(&self.scrub_seconds) {
            return Err(Error::invalid(
                "scrub_seconds must be between 1 second and 7 days",
            ));
        }
        if self.checkpoint_interval == 0
            || self.checkpoint_seconds == 0
            || self.checkpoint_seconds > 86400
        {
            return Err(Error::invalid("invalid checkpoint policy"));
        }
        let mut identities = std::collections::BTreeSet::new();
        let mut tokens = std::collections::BTreeSet::new();
        for a in &self.accounts {
            validate_name(&a.id)?;
            let mut grants = std::collections::BTreeSet::new();
            for db in &a.databases {
                validate_name(db)?;
                if !grants.insert(db) {
                    return Err(Error::invalid("duplicate database grant"));
                }
            }
            if a.token_hash.len() != 64
                || !a
                    .token_hash
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                || !identities.insert(&a.id)
                || !tokens.insert(&a.token_hash)
                || a.role != Access::Admin && a.databases.is_empty()
            {
                return Err(Error::invalid(
                    "each account needs a unique ID, unique lowercase token hash and explicit database grants",
                ));
            }
        }
        let mut addresses = std::collections::BTreeSet::new();
        let mut members = self.initial()?;
        if self.peers.keys().any(|&id| id == 0) {
            return Err(Error::invalid("peer IDs start at one"));
        }
        members.extend(self.peers.clone());
        if let Some(p) = members.get(&self.node_id)
            && *p != self.peer()
        {
            return Err(Error::invalid(
                "advertised endpoints disagree with voter configuration",
            ));
        }
        members.insert(self.node_id, self.peer());
        if let Some(tls) = &self.tls {
            let mut hashes = std::collections::BTreeSet::new();
            if members
                .keys()
                .any(|id| !tls.peer_fingerprints.contains_key(id))
            {
                return Err(Error::invalid("missing peer certificate fingerprint"));
            }
            for (&id, v) in &tls.peer_fingerprints {
                if id == 0
                    || v.len() != 64
                    || !v
                        .bytes()
                        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                    || !hashes.insert(v)
                {
                    return Err(Error::invalid(
                        "each member needs a distinct peer certificate fingerprint",
                    ));
                }
            }
        }
        for (id, m) in members {
            if let Some(v) = self.voters.get((id - 1) as usize)
                && *v != m.raft
            {
                return Err(Error::invalid("Raft voter address mismatch"));
            }
            for a in m.addresses() {
                if a.ip().is_unspecified() {
                    return Err(Error::invalid("advertised endpoints require concrete IPs"));
                }
                if a.port() == 0 || self.local() && !a.ip().is_loopback() || !addresses.insert(a) {
                    return Err(Error::invalid(
                        "invalid, duplicate or unsafe listener address",
                    ));
                }
            }
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn graphql_origins_are_explicit_and_exact() {
        let mut policy = Graphql::default();
        assert!(!policy.allows("https://client.test"));
        policy.allowed_origins = vec!["https://client.test".into(), "custom://desktop".into()];
        policy.validate().unwrap();
        assert!(policy.allows("custom://desktop"));
        assert!(!policy.allows("https://client.test:1234"));
        assert!(!policy.allows("https://client.test.invalid"));
        policy.allowed_origins.push("*".into());
        assert!(policy.validate().is_err());
        policy.allowed_origins = vec!["*".into()];
        policy.validate().unwrap();
        assert!(policy.allows("null"));
        for bad in [
            "",
            "example.com",
            "https://*.test",
            "https://user@host",
            "http://host:99999",
            "https://host/path",
            "https://host?key",
        ] {
            policy.allowed_origins = vec![bad.into()];
            assert!(policy.validate().is_err(), "{bad}");
        }
    }

    #[test]
    fn init_local_is_fresh_and_loopback_only() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("fresh");
        assert!(Config::init_local(&dir, "lab", 65533).is_err());
        assert!(!dir.exists());
        let original = Config::init_local(&dir, "plant", 8086).unwrap();
        assert!(Config::init_local(&dir, "other", 18086).is_err());
        let copy = Config::load(&dir.join("node.json")).unwrap();
        assert!(copy.local() && copy.single());
        assert_eq!(copy.cluster_id, original.cluster_id);
        assert_eq!(copy.database, "plant");
        assert_eq!(copy.data_dir, dir.join("data"));
        assert_eq!(copy.admin.to_string(), "127.0.0.1:8089");
    }
    #[test]
    fn standalone_http_requires_explicit_lan_reader() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::init_local(&root.path().join("test"), "lab", 8086).unwrap();
        cfg.http = "0.0.0.0:8086".parse().unwrap();
        cfg.advertise_address = Some("127.0.0.1".parse().unwrap());
        assert!(cfg.validate().is_err());
        cfg.lan_reader = Some(LanReader {
            address: "192.168.1.7".parse().unwrap(),
            database: "lab".into(),
        });
        cfg.validate().unwrap();
        cfg.admin = "0.0.0.0:8089".parse().unwrap();
        cfg.validate().unwrap();
        cfg.http = "127.0.0.1:8086".parse().unwrap();
        cfg.lan_reader = None;
        assert!(cfg.validate().is_err());
    }
    #[test]
    fn local_only() {
        let mut cfg:Config=serde_json::from_str(r#"{"cluster_id":"test","node_id":1,"http":"127.0.0.1:8080","postgres":"127.0.0.1:8081","raft":"127.0.0.1:8082","admin":"127.0.0.1:8083","voters":["127.0.0.1:8082","127.0.0.1:8092","127.0.0.1:8102"],"data_dir":"data","database":"test","profile":"local-test"}"#).unwrap();
        cfg.validate().unwrap();
        cfg.bind_address = Some("0.0.0.0".parse().unwrap());
        assert!(cfg.validate().is_err());
        assert_eq!(cfg.listeners().raft, cfg.raft);
        assert_eq!(cfg.listeners().admin.to_string(), "0.0.0.0:8083");
        assert_eq!(cfg.peer().http, cfg.http);
        cfg.advertise_address = Some("192.0.2.10".parse().unwrap());
        assert_eq!(cfg.peer().postgres.to_string(), "192.0.2.10:8081");
        assert_eq!(cfg.peer().raft, cfg.raft);
        cfg.advertise_address = None;
        cfg.bind_address = None;
        cfg.http = "0.0.0.0:8080".parse().unwrap();
        assert!(cfg.validate().is_err());
        cfg.profile = "secure".into();
        assert!(cfg.validate().is_err());
        cfg.profile = "lan-read-test".into();
        cfg.advertise_address = Some("127.0.0.1".parse().unwrap());
        cfg.postgres = "0.0.0.0:8081".parse().unwrap();
        assert!(cfg.validate().is_err());
        cfg.lan_reader = Some(LanReader {
            address: "192.168.10.1".parse().unwrap(),
            database: "lab".into(),
        });
        cfg.validate().unwrap();
        let reader = cfg.lan_reader.as_ref().unwrap();
        assert!(reader.allows("192.168.10.9".parse().unwrap()));
        assert!(!reader.allows("192.168.11.9".parse().unwrap()));
        assert!(!reader.allows("203.0.113.1".parse().unwrap()));
        cfg.admin = "0.0.0.0:8083".parse().unwrap();
        assert!(cfg.validate().is_err());
    }
}
