mod file;
use crate::{
    error::{Error, Result},
    schema::validate_name,
};
pub use file::NodeFile;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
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
#[derive(schemars::JsonSchema, Clone, Deserialize, Serialize)]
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
#[derive(schemars::JsonSchema, Clone, Deserialize, Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Access {
    Monitor,
    Reader,
    Writer,
    Admin,
}
#[derive(schemars::JsonSchema, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    pub id: String,
    /// Lowercase SHA-256 digest from monsterdb token, or Argon2id hash from monsterdb password.
    /// Never the secret itself.
    #[schemars(regex(
        pattern = r"^([a-f0-9]{64}|\$argon2id\$v=19\$m=[0-9]+,t=[0-9]+,p=[0-9]+\$[A-Za-z0-9+/]+\$[A-Za-z0-9+/]+)$"
    ))]
    pub token_hash: String,
    pub role: Access,
    #[serde(default)]
    pub databases: Vec<String>,
}
/// Passwordless access from explicit private IPv4 ranges in a test lab.
#[derive(schemars::JsonSchema, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AnonymousAccess {
    /// Allowed client networks in private IPv4 CIDR notation. Use /32 for one host.
    #[schemars(with = "Vec<String>", length(min = 1))]
    pub allowed_cidrs: Vec<ipnet::Ipv4Net>,
    pub database: String,
}
impl AnonymousAccess {
    pub fn allows_connection(&self, peer: IpAddr, local: IpAddr) -> bool {
        lan_connection(&self.allowed_cidrs, peer, local)
    }
}
/// Unencrypted account logins from explicit private IPv4 ranges.
#[derive(schemars::JsonSchema, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PasswordAccess {
    /// Allowed client networks in private IPv4 CIDR notation. Use /32 for one host.
    #[schemars(with = "Vec<String>", length(min = 1))]
    pub allowed_cidrs: Vec<ipnet::Ipv4Net>,
}
impl PasswordAccess {
    pub fn allows_connection(&self, peer: IpAddr, local: IpAddr) -> bool {
        lan_connection(&self.allowed_cidrs, peer, local)
    }
}
pub(crate) fn valid_lan_networks(networks: &[ipnet::Ipv4Net]) -> bool {
    !networks.is_empty()
        && networks.iter().all(|net| {
            net.addr() == net.network()
                && net.network().is_private()
                && net.broadcast().is_private()
        })
}

pub(crate) fn lan_connection(networks: &[ipnet::Ipv4Net], peer: IpAddr, local: IpAddr) -> bool {
    matches!(local, IpAddr::V4(v) if v.is_private())
        && matches!(peer, IpAddr::V4(v) if v.is_private() && networks.iter().any(|net| net.contains(&v)))
}
#[derive(schemars::JsonSchema, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Graphql {
    #[serde(default)]
    /// Exact scheme://host[:port] origins, or a single wildcard for public test data.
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

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ActiveActive {
    /// Node that creates databases and tables and applies settings. Both nodes
    /// can change ordinary SQL rows and measurements.
    #[schemars(range(min = 1, max = 2))]
    pub catalog_owner: u64,
    /// Wait for both copies before reporting success. On timeout a local commit may have succeeded.
    #[serde(default)]
    pub require_two_copies: bool,
    /// Maximum wait for the other node to apply a local batch, in milliseconds.
    #[serde(default = "active_timeout")]
    #[schemars(range(min = 100, max = 60000))]
    pub ack_timeout_ms: u64,
    /// Maximum unacknowledged encoded payload per node. Full queues reject writes.
    #[serde(default = "queue_bytes")]
    #[schemars(range(min = 1024))]
    pub max_queue_bytes: u64,
    /// Keep at least this much free disk space before accepting local writes.
    #[serde(default = "reserve_bytes")]
    #[schemars(range(min = 1048576))]
    pub reserve_bytes: u64,
    /// Report a clock difference between the two hosts above this value, in milliseconds.
    #[serde(default = "clock_skew")]
    #[schemars(range(min = 10, max = 60000))]
    pub clock_skew_warning_ms: u64,
    /// Never apply changes stamped further ahead of this node's clock, in milliseconds.
    /// A connected writer whose clock is further ahead of its peer rejects writes.
    #[serde(default = "clock_drift")]
    #[schemars(range(min = 1000, max = 3155760000000u64))]
    pub max_clock_drift_ms: u64,
}
fn clock_skew() -> u64 {
    1000
}
fn clock_drift() -> u64 {
    60_000
}
fn active_timeout() -> u64 {
    1000
}
fn queue_bytes() -> u64 {
    64 << 30
}
fn reserve_bytes() -> u64 {
    1 << 30
}

/// SQL, InfluxQL and PromQL statements and MCP tool calls shown in `monsterdb.query_log`.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct QueryLogging {
    /// Recent entries to keep in the memory of this node. 0 turns the log off.
    #[schemars(range(min = 0, max = 10000))]
    pub entries: usize,
}
impl Default for QueryLogging {
    fn default() -> Self {
        Self { entries: 1000 }
    }
}
impl QueryLogging {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Checks of the published Parquet files before a starting node becomes ready.
#[derive(
    Clone, Copy, Debug, Default, Serialize, Deserialize, schemars::JsonSchema, PartialEq, Eq,
)]
#[serde(rename_all = "lowercase")]
pub enum StartupVerification {
    /// Check the size and SHA-256 of every file.
    #[default]
    Full,
    /// Check that every table file exists with the expected size. Verify checksums in the
    /// background after startup.
    Quick,
}

/// Validated runtime settings. NodeFile owns the external configuration format.
#[derive(Clone)]
pub struct Config {
    pub mcp: Option<crate::mcp::config::Mcp>,
    pub graphql: Graphql,
    pub query_log: QueryLogging,
    pub anonymous_read_access: Option<AnonymousAccess>,
    pub anonymous_write_access: Option<AnonymousAccess>,
    pub password_access: Option<PasswordAccess>,
    pub min_password_length: usize,
    /// Overrides only the three client listener IPs, never Raft.
    pub bind_address: Option<IpAddr>,
    /// Client IP published in peer records. Ports come from the endpoints.
    pub advertise_address: Option<IpAddr>,
    pub cluster_id: String,
    pub node_id: u64,
    pub http: SocketAddr,
    pub postgres: SocketAddr,
    pub raft: SocketAddr,
    pub admin: SocketAddr,
    pub voters: Vec<SocketAddr>,
    pub data_dir: PathBuf,
    /// Destination of time-range exports. See [`Config::exports`] for the default.
    pub export_dir: Option<PathBuf>,
    /// Node-local read-only root for external Parquet tables.
    pub external_dir: Option<PathBuf>,
    pub database: String,
    pub profile: String,
    pub pair_timeout: Option<u64>,
    pub pair_two_copies: bool,
    pub active_active: Option<ActiveActive>,
    pub election: Election,
    pub peers: BTreeMap<u64, Peer>,
    pub tls: Option<Tls>,
    pub accounts: Vec<Account>,
    pub checkpoint_interval: u64,
    pub retained_logs: u64,
    pub checkpoint_seconds: u64,
    /// Combined per-node budget for outgoing Parquet snapshot data.
    pub snapshot_bytes_per_second: u64,
    pub scrub_seconds: u64,
    pub startup_verification: StartupVerification,
    /// Memory for the key index of time series.
    pub index_memory_bytes: u64,
    /// Memory for the keys and indexes of ordinary tables, or 0.
    pub table_memory_bytes: u64,
    pub test_controls: bool,
}
/// Failure detection between the voters of a majority cluster. Use the same
/// values on all nodes.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct Election {
    /// Interval of the leader's heartbeats, also the time limit for a single replication
    /// request. Keep it above the round trip plus the time to sync the log.
    #[schemars(range(min = 50, max = 2000))]
    pub heartbeat_ms: u64,
    /// Shortest wait without a leader before an election. At least three heartbeats.
    #[schemars(range(min = 150, max = 30000))]
    pub timeout_min_ms: u64,
    /// Longest random wait. At least two heartbeats above timeout_min_ms.
    #[schemars(range(min = 250, max = 60000))]
    pub timeout_max_ms: u64,
}
impl Default for Election {
    fn default() -> Self {
        Self {
            heartbeat_ms: 160,
            timeout_min_ms: 650,
            timeout_max_ms: 1200,
        }
    }
}
impl Election {
    fn validate(&self) -> Result<()> {
        let beat = self.heartbeat_ms;
        if !(50..=2000).contains(&beat)
            || !(beat * 3..=30_000).contains(&self.timeout_min_ms)
            || !(self.timeout_min_ms + beat * 2..=60_000).contains(&self.timeout_max_ms)
        {
            return Err(Error::invalid(
                "cluster.election needs heartbeat_ms within 50..2000, timeout_min_ms of at least 3 heartbeats up to 30000, and timeout_max_ms at least 2 heartbeats above it up to 60000",
            ));
        }
        Ok(())
    }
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
fn index_memory() -> u64 {
    1 << 30
}
fn checkpoint_seconds() -> u64 {
    30
}
impl Config {
    /// Initialize only fresh local labs. This path never initializes Raft,
    /// reuses a data directory or generates external credentials.
    pub fn init_local(dir: &Path, database: &str, port: u16) -> anyhow::Result<Self> {
        use std::{fs, io::Write};
        let template = NodeFile::standalone(database, port)?;
        let yaml = template.yaml()?;
        let cfg = Config::from(template);
        cfg.validate()?;
        fs::create_dir(dir)?;
        let mut file = fs::File::create_new(dir.join("node.yaml"))?;
        file.write_all(yaml.as_bytes())?;
        file.sync_all()?;
        Ok(cfg)
    }

    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let mut cfg = Self::from(NodeFile::read(path)?);
        if let Some(mcp) = &mut cfg.mcp {
            mcp.resolve_paths(path.parent().unwrap_or(Path::new(".")));
        }
        if cfg.data_dir.is_relative() {
            cfg.data_dir = path.parent().unwrap_or(Path::new(".")).join(&cfg.data_dir)
        }
        for dir in [&mut cfg.export_dir, &mut cfg.external_dir]
            .into_iter()
            .flatten()
        {
            if dir.is_relative() {
                *dir = path.parent().unwrap_or(Path::new(".")).join(&*dir)
            }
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
    pub fn exports(&self) -> PathBuf {
        self.export_dir
            .clone()
            .unwrap_or_else(|| self.data_dir.join("exports"))
    }
    pub fn local(&self) -> bool {
        matches!(
            self.profile.as_str(),
            "local-test" | "local-pair" | "local-active-active" | "standalone" | "lan-read-test"
        )
    }
    pub fn pair(&self) -> bool {
        matches!(self.profile.as_str(), "local-pair" | "secure-pair")
    }
    pub fn dual(&self) -> bool {
        matches!(
            self.profile.as_str(),
            "local-active-active" | "secure-active-active"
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
        if let Some(dir) = &self.external_dir {
            // Do not probe a network mount at startup. Resolve links on the file worker.
            crate::external::check_roots(dir, &self.data_dir, &self.exports())?;
        }
        if let Some(mcp) = &self.mcp {
            mcp.validate(self)?;
        }
        let scoped_lan = matches!(
            self.profile.as_str(),
            "standalone" | "local-pair" | "local-active-active"
        );
        if self.profile == "lan-read-test" && self.anonymous_read_access.is_none() {
            return Err(Error::invalid(
                "lan-read-test requires an explicit anonymous_read_access",
            ));
        }
        if self.anonymous_read_access.is_some() && !scoped_lan && self.profile != "lan-read-test" {
            return Err(Error::invalid(
                "anonymous_read_access requires standalone, local-pair, local-active-active or lan-read-test",
            ));
        }
        if self.anonymous_write_access.is_some() && !scoped_lan {
            return Err(Error::invalid(
                "anonymous_write_access requires standalone, local-pair or local-active-active",
            ));
        }
        if self.password_access.is_some() && self.profile != "standalone" {
            return Err(Error::invalid(
                "password_access requires the standalone profile",
            ));
        }
        for lan in [&self.anonymous_read_access, &self.anonymous_write_access]
            .into_iter()
            .flatten()
        {
            validate_name(&lan.database)?;
        }
        let anonymous =
            |a: &'_ Option<AnonymousAccess>| a.as_ref().map(|a| a.allowed_cidrs.clone());
        for (name, networks) in [
            (
                "anonymous_read_access",
                anonymous(&self.anonymous_read_access),
            ),
            (
                "anonymous_write_access",
                anonymous(&self.anonymous_write_access),
            ),
            (
                "password_access",
                self.password_access
                    .as_ref()
                    .map(|a| a.allowed_cidrs.clone()),
            ),
        ] {
            let Some(networks) = networks else { continue };
            if !valid_lan_networks(&networks) {
                return Err(Error::invalid(format!(
                    "{name}.allowed_cidrs requires one or more private IPv4 networks with zero host bits"
                )));
            }
            if self.test_controls || self.bind_address.is_some() {
                return Err(Error::invalid("LAN access requires scoped data listeners"));
            }
        }
        let listeners = self.listeners().addresses();
        for (i, addr) in listeners.iter().enumerate() {
            let reads = self.anonymous_read_access.is_some()
                && (*addr == self.http
                    || *addr == self.postgres
                    || (self.profile == "standalone" && *addr == self.admin));
            // Anonymous writes only ever use the HTTP data listener.
            let writes = self.anonymous_write_access.is_some() && *addr == self.http;
            let accounts = self.password_access.is_some() && *addr != self.raft;
            let lan_data = (reads || writes || accounts)
                && addr.ip() == IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED);
            if self.local() && !addr.ip().is_loopback() && !lan_data {
                return Err(Error::invalid(
                    "local profiles require loopback listeners. To accept LAN clients, listen on 0.0.0.0 and configure anonymous_read_access, anonymous_write_access or, for standalone, password_access",
                ));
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
        if self
            .pair_timeout
            .is_some_and(|t| !self.pair() || !(100..=60000).contains(&t))
        {
            return Err(Error::invalid(
                "cluster.pair needs pair mode and ack_timeout_ms within 100..60000",
            ));
        }
        self.election.validate()?;
        if self.query_log.entries > 10_000 {
            return Err(Error::invalid("query_log.entries must be within 0..10000"));
        }
        if self.election != Election::default() && (self.pair() || self.dual() || self.single()) {
            return Err(Error::invalid(
                "cluster.election applies to majority clusters only",
            ));
        }
        if self.dual() != self.active_active.is_some() {
            return Err(Error::invalid(
                "cluster.active_active is required exclusively for active-active profiles",
            ));
        }
        if let Some(policy) = &self.active_active
            && (!(1..=2).contains(&policy.catalog_owner)
                || !(100..=60_000).contains(&policy.ack_timeout_ms)
                || policy.max_queue_bytes < 1024
                || policy.reserve_bytes < 1 << 20
                || !(10..=60_000).contains(&policy.clock_skew_warning_ms)
                || !(1000..=3_155_760_000_000).contains(&policy.max_clock_drift_ms)
                || policy.max_clock_drift_ms < policy.clock_skew_warning_ms)
        {
            return Err(Error::invalid(
                "invalid active-active policy, owner, capacity or clock limits",
            ));
        }
        if self.pair() || self.dual() {
            if self.voters.len() != 2 || self.node_id > 2 || self.peers.keys().any(|id| *id > 2) {
                return Err(Error::invalid(
                    "pair requires exactly two endpoints and IDs 1 and 2",
                ));
            }
        } else if self.single() {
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
            if self.tls.is_some() {
                return Err(Error::invalid("TLS requires a secure profile"));
            }
            if self.accounts.is_empty() == self.password_access.is_some() {
                return Err(Error::invalid(
                    "accounts without TLS require the standalone profile with both security.password_access and security.accounts. Otherwise use a secure profile with TLS",
                ));
            }
        } else if !matches!(
            self.profile.as_str(),
            "secure" | "secure-pair" | "secure-standalone" | "secure-active-active"
        ) || self.tls.is_none()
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
        if !(1 << 20..=1 << 40).contains(&self.index_memory_bytes) {
            return Err(Error::invalid(
                "index_memory_bytes must be between 1 MiB and 1 TiB",
            ));
        }
        if self.table_memory_bytes > 1 << 40 {
            return Err(Error::invalid("table_memory_bytes must not exceed 1 TiB"));
        }
        if self.checkpoint_interval == 0
            || self.checkpoint_seconds == 0
            || self.checkpoint_seconds > 86400
        {
            return Err(Error::invalid("invalid checkpoint policy"));
        }
        if !(1..=1024).contains(&self.min_password_length) {
            return Err(Error::invalid(
                "min_password_length must be between 1 and 1024",
            ));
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
            let password = crate::password::is_hash(&a.token_hash);
            if password {
                crate::password::validate(&a.token_hash)?;
            }
            if !password
                && (a.token_hash.len() != 64
                    || !a
                        .token_hash
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()))
                || !identities.insert(&a.id)
                || !tokens.insert(&a.token_hash)
                || a.role != Access::Admin && a.databases.is_empty()
            {
                return Err(Error::invalid(
                    "each account needs a unique ID, unique lowercase token hash or Argon2id password hash and explicit database grants",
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
                {
                    return Err(Error::invalid(format!(
                        "peer_fingerprints entry {id} must be a node ID of at least 1 with 64 lowercase hex characters and no separators"
                    )));
                }
                if !hashes.insert(v) {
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
    fn yaml_only_strict_nested_fields_and_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.yml");
        let valid = "# a comment\nprofile: standalone\ndatabase: lab\ncluster:\n  cluster_id: stable\n  node_id: 1\n  voters: ['127.0.0.1:8088']\nnetwork:\n  http: 127.0.0.1:8086\n  postgres: 127.0.0.1:8087\n  raft: 127.0.0.1:8088\n  admin: 127.0.0.1:8089\nstorage:\n  data_dir: data\n";
        std::fs::write(&path, valid).unwrap();
        let config = Config::load(&path).unwrap();
        assert_eq!(config.data_dir, dir.path().join("data"));
        assert!(config.external_dir.is_none());
        std::fs::write(&path, format!("{valid}  external_dir: offline/files\n")).unwrap();
        assert_eq!(
            Config::load(&path).unwrap().external_dir,
            Some(dir.path().join("offline/files"))
        );
        assert_eq!(config.exports(), dir.path().join("data").join("exports"));
        assert_eq!(config.checkpoint_interval, checkpoint_interval());
        assert!(config.graphql.allowed_origins.is_empty());
        std::fs::write(&path, format!("{valid}  export_dir: out\n")).unwrap();
        assert_eq!(
            Config::load(&path).unwrap().exports(),
            dir.path().join("out")
        );
        std::fs::write(&path, valid).unwrap();
        let json_path = path.with_extension("json");
        std::fs::write(&json_path, valid).unwrap();
        assert!(Config::load(&json_path).is_err());
        let json = serde_json::to_string(&NodeFile::read(&path).unwrap()).unwrap();
        for bad in [
            json,
            format!("{valid}  typo: true\n"),
            format!("{valid}  data_dir: duplicate\n"),
            format!("{valid}  export_dir: ''\n"),
            format!("{valid}  external_dir: ''\n"),
            format!("{valid}  external_dir: data/inputs\n"),
            format!("{valid}  external_dir: .\n"),
            format!("{valid}  export_dir: out\n  external_dir: files/../out\n"),
            format!("{valid}  checkpoint_seconds: 0\n"),
            format!("{valid}---\n{valid}"),
            format!("{valid}data_dir: flat\n"),
            format!("{valid}security:\n  accounts: []\n  tls_typo: 1\n"),
        ] {
            std::fs::write(&path, &bad).unwrap();
            assert!(Config::load(&path).is_err(), "unexpectedly accepted {bad}");
        }
    }

    #[test]
    fn election_timeouts_stay_above_the_heartbeat() {
        let check = |heartbeat_ms, timeout_min_ms, timeout_max_ms| {
            Election {
                heartbeat_ms,
                timeout_min_ms,
                timeout_max_ms,
            }
            .validate()
            .is_ok()
        };
        assert!(Election::default().validate().is_ok());
        assert!(check(400, 2000, 4000) && check(50, 150, 250) && check(2000, 30_000, 60_000));
        for (beat, min, max) in [
            (49, 650, 1200),
            (2001, 30_000, 60_000),
            (400, 1199, 4000),
            (160, 650, 969),
            (160, 30_001, 60_000),
            (160, 650, 60_001),
            (u64::MAX, u64::MAX, u64::MAX),
        ] {
            assert!(!check(beat, min, max), "{beat} {min} {max}");
        }
    }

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
        let copy = Config::load(&dir.join("node.yaml")).unwrap();
        assert!(copy.local() && copy.single());
        assert_eq!(copy.cluster_id, original.cluster_id);
        assert_eq!(copy.database, "plant");
        assert_eq!(copy.data_dir, dir.join("data"));
        assert_eq!(copy.admin.to_string(), "127.0.0.1:8089");
    }
    #[test]
    fn anonymous_read_access_matches_only_listed_clients() {
        let reader = AnonymousAccess {
            allowed_cidrs: vec![
                "192.168.1.128/25".parse().unwrap(),
                "10.1.2.3/32".parse().unwrap(),
            ],
            database: "lab".into(),
        };
        let client = "10.1.2.3".parse().unwrap();
        let server = "192.168.1.7".parse().unwrap();
        assert!(reader.allows_connection(client, "192.168.1.7".parse().unwrap()));
        assert!(!reader.allows_connection(client, "203.0.113.1".parse().unwrap()));
        for ip in ["192.168.1.128", "192.168.1.254", "10.1.2.3"] {
            assert!(
                reader.allows_connection(ip.parse().unwrap(), server),
                "{ip}"
            );
        }
        for ip in ["192.168.1.127", "10.1.2.4", "::1"] {
            assert!(
                !reader.allows_connection(ip.parse().unwrap(), server),
                "{ip}"
            );
        }
    }

    #[test]
    fn anonymous_read_access_requires_private_network_addresses() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::init_local(&root.path().join("test"), "lab", 8086).unwrap();
        for cidr in [
            None,
            Some("192.168.1.7/24"),
            Some("10.0.0.0/7"),
            Some("203.0.113.0/24"),
        ] {
            cfg.anonymous_read_access = Some(AnonymousAccess {
                allowed_cidrs: cidr.into_iter().map(|s| s.parse().unwrap()).collect(),
                database: "lab".into(),
            });
            assert!(cfg.validate().is_err(), "{cidr:?}");
        }
    }

    #[test]
    fn standalone_http_requires_explicit_anonymous_read_access() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::init_local(&root.path().join("test"), "lab", 8086).unwrap();
        cfg.http = "0.0.0.0:8086".parse().unwrap();
        cfg.advertise_address = Some("127.0.0.1".parse().unwrap());
        assert!(cfg.validate().is_err());
        cfg.anonymous_read_access = Some(AnonymousAccess {
            allowed_cidrs: vec!["192.168.1.0/24".parse().unwrap()],
            database: "lab".into(),
        });
        cfg.validate().unwrap();
        cfg.admin = "0.0.0.0:8089".parse().unwrap();
        cfg.validate().unwrap();
        cfg.http = "127.0.0.1:8086".parse().unwrap();
        cfg.anonymous_read_access = None;
        assert!(cfg.validate().is_err());
    }
    #[test]
    fn anonymous_write_access_opens_only_the_http_listener() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::init_local(&root.path().join("test"), "lab", 8086).unwrap();
        cfg.http = "0.0.0.0:8086".parse().unwrap();
        cfg.advertise_address = Some("127.0.0.1".parse().unwrap());
        cfg.anonymous_write_access = Some(AnonymousAccess {
            allowed_cidrs: vec!["192.168.1.0/24".parse().unwrap()],
            database: "lab".into(),
        });
        cfg.validate().unwrap();
        for listener in ["postgres", "admin"] {
            let mut open = cfg.clone();
            match listener {
                "postgres" => open.postgres = "0.0.0.0:8087".parse().unwrap(),
                _ => open.admin = "0.0.0.0:8089".parse().unwrap(),
            }
            assert!(open.validate().is_err(), "{listener}");
        }
        cfg.profile = "secure-standalone".into();
        assert!(cfg.validate().is_err());
    }
    #[test]
    fn password_access_requires_standalone_accounts_and_listed_networks() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::init_local(&root.path().join("test"), "lab", 8086).unwrap();
        for addr in [&mut cfg.http, &mut cfg.postgres, &mut cfg.admin] {
            addr.set_ip(std::net::Ipv4Addr::UNSPECIFIED.into());
        }
        cfg.advertise_address = Some("127.0.0.1".parse().unwrap());
        let account = Account {
            id: "root".into(),
            token_hash: "a".repeat(64),
            role: Access::Admin,
            databases: vec![],
        };
        cfg.accounts = vec![account];
        assert!(cfg.validate().is_err(), "accounts alone");
        cfg.password_access = Some(PasswordAccess {
            allowed_cidrs: vec!["192.168.1.0/24".parse().unwrap()],
        });
        cfg.validate().unwrap();
        let access = cfg.password_access.as_ref().unwrap();
        let server = "192.168.1.7".parse().unwrap();
        assert!(access.allows_connection("192.168.1.9".parse().unwrap(), server));
        assert!(!access.allows_connection("192.168.2.9".parse().unwrap(), server));

        let grant = AnonymousAccess {
            allowed_cidrs: vec!["192.168.1.0/24".parse().unwrap()],
            database: "lab".into(),
        };
        let mut both = cfg.clone();
        both.anonymous_read_access = Some(grant.clone());
        both.anonymous_write_access = Some(grant);
        both.validate().unwrap();
        let mut bad = cfg.clone();
        bad.accounts.clear();
        assert!(bad.validate().is_err(), "no accounts");
        let mut bad = cfg.clone();
        bad.raft.set_ip(std::net::Ipv4Addr::UNSPECIFIED.into());
        assert!(bad.validate().is_err(), "remote Raft");
        for cidrs in [vec![], vec!["0.0.0.0/0".parse().unwrap()]] {
            let mut bad = cfg.clone();
            bad.password_access = Some(PasswordAccess {
                allowed_cidrs: cidrs,
            });
            assert!(bad.validate().is_err());
        }
        for profile in ["secure-standalone", "local-test", "lan-read-test"] {
            let mut bad = cfg.clone();
            bad.profile = profile.into();
            assert!(bad.validate().is_err(), "{profile}");
        }
    }
    #[test]
    fn pair_lan_grants_are_scoped_to_data_listeners() {
        let mut cfg = Config::from(NodeFile::standalone("scada", 8086).unwrap());
        cfg.profile = "local-pair".into();
        cfg.voters.push("127.0.0.1:8098".parse().unwrap());
        check_lan_grants(cfg, "secure-pair");
    }
    #[test]
    fn both_local_active_active_writers_support_scoped_lan_grants() {
        for id in [1, 2] {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join(format!("examples/active-active-{id}.yaml"));
            let cfg = Config::load(&path).unwrap();
            assert_eq!(cfg.node_id, id);
            assert!(cfg.dual());
            assert!(cfg.anonymous_read_access.is_none() && cfg.anonymous_write_access.is_none());
            check_lan_grants(cfg, "secure-active-active");
        }
    }
    fn check_lan_grants(mut cfg: Config, secure_profile: &str) {
        let grant = AnonymousAccess {
            allowed_cidrs: vec!["192.168.1.0/24".parse().unwrap()],
            database: cfg.database.clone(),
        };
        let local_pg = cfg.postgres;
        let wildcard = std::net::Ipv4Addr::UNSPECIFIED.into();
        cfg.anonymous_read_access = Some(grant.clone());
        cfg.anonymous_write_access = Some(grant);
        cfg.validate().unwrap();
        cfg.advertise_address = Some("127.0.0.1".parse().unwrap());
        cfg.http.set_ip(wildcard);
        cfg.postgres.set_ip(wildcard);
        cfg.validate().unwrap();
        let mut exposed = cfg.clone();
        exposed.admin.set_ip(wildcard);
        assert!(exposed.validate().is_err());
        let mut exposed = cfg.clone();
        exposed.raft.set_ip(wildcard);
        assert!(exposed.validate().is_err());
        let mut secure = cfg.clone();
        secure.profile = secure_profile.into();
        assert!(
            secure
                .validate()
                .unwrap_err()
                .message
                .contains("anonymous_read_access")
        );
        secure.anonymous_read_access = None;
        assert!(
            secure
                .validate()
                .unwrap_err()
                .message
                .contains("anonymous_write_access")
        );
        let mut reader = cfg.clone();
        reader.anonymous_write_access = None;
        reader.validate().unwrap();
        cfg.anonymous_read_access = None;
        assert!(cfg.validate().is_err());
        cfg.postgres = local_pg;
        cfg.validate().unwrap();
        cfg.anonymous_write_access = None;
        assert!(cfg.validate().is_err());
    }
    #[test]
    fn local_only() {
        let mut cfg = Config::from(NodeFile::standalone("test", 8080).unwrap());
        cfg.profile = "local-test".into();
        cfg.voters.extend([
            "127.0.0.1:8092".parse::<SocketAddr>().unwrap(),
            "127.0.0.1:8102".parse().unwrap(),
        ]);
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
        cfg.anonymous_read_access = Some(AnonymousAccess {
            allowed_cidrs: vec!["192.168.10.0/24".parse().unwrap()],
            database: "lab".into(),
        });
        cfg.validate().unwrap();
        let reader = cfg.anonymous_read_access.as_ref().unwrap();
        let server = "192.168.10.1".parse().unwrap();
        assert!(reader.allows_connection("192.168.10.9".parse().unwrap(), server));
        assert!(!reader.allows_connection("192.168.11.9".parse().unwrap(), server));
        assert!(!reader.allows_connection("203.0.113.1".parse().unwrap(), server));
        cfg.admin = "0.0.0.0:8083".parse().unwrap();
        assert!(cfg.validate().is_err());
    }
}
