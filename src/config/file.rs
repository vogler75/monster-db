//! Public YAML format. Keep file structure separate from resolved runtime paths.
use super::*;
use schemars::JsonSchema;

/// MonsterDB node configuration. Use a single YAML block mapping.
#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(title = "MonsterDB node configuration")]
pub struct NodeFile {
    /// Deployment and authentication mode. Changing replication mode requires new storage.
    pub profile: Profile,
    /// Initial database name and local PostgreSQL username.
    #[schemars(length(min = 1, max = 255))]
    pub database: String,
    /// Stable node identity and ordered initial membership.
    pub cluster: Cluster,
    /// Listener addresses, including port numbers.
    pub network: Network,
    /// Data directory and persistence policies.
    pub storage: Storage,
    /// Authentication, TLS and optional private test network access.
    #[serde(default, skip_serializing_if = "Security::is_empty")]
    pub security: Security,
    /// Cross-origin policy for the management API.
    #[serde(default)]
    pub graphql: Graphql,
    /// Dedicated Model Context Protocol listener. Omit to keep MCP disabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<crate::mcp::config::Mcp>,
    /// Log of the last SQL, InfluxQL and PromQL statements, in memory only.
    #[serde(default, skip_serializing_if = "QueryLogging::is_default")]
    pub query_log: QueryLogging,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    Standalone,
    SecureStandalone,
    LocalPair,
    SecurePair,
    LocalActiveActive,
    SecureActiveActive,
    LocalTest,
    LanReadTest,
    Secure,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    /// Optional two-node replication policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pair: Option<PairConfig>,
    /// Two independent writers for all native time-series tables with nullable fields.
    /// Required only in active-active profiles. Table membership follows the catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_active: Option<ActiveActive>,
    /// Heartbeat and election timing of a majority cluster. Raise it for slow or variable links.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    election: Option<Election>,
    /// Unique deployment identifier. Keep unchanged across restarts.
    #[schemars(length(min = 1, max = 128), regex(pattern = r"^[A-Za-z0-9._-]+$"))]
    cluster_id: String,
    /// One-based node ID. A standalone node always uses 1.
    #[schemars(range(min = 1))]
    node_id: u64,
    /// Peer addresses ordered by node ID. One standalone endpoint, two pair or active-active endpoints or 3–31 voters.
    #[schemars(length(min = 1, max = 31))]
    voters: Vec<SocketAddr>,
    /// Optional complete endpoint overrides, keyed by numeric node ID.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    peers: BTreeMap<u64, Peer>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Network {
    /// HTTP time-series API.
    http: SocketAddr,
    /// PostgreSQL wire protocol.
    postgres: SocketAddr,
    /// Private Raft transport.
    raft: SocketAddr,
    /// GraphQL, dashboard and administration.
    admin: SocketAddr,
    /// Override the listening IP for client ports only. Raft is unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bind_address: Option<IpAddr>,
    /// Concrete IP published for client endpoints in membership records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    advertise_address: Option<IpAddr>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Storage {
    /// Dedicated node directory, absolute or relative to this YAML file.
    #[schemars(length(min = 1))]
    data_dir: PathBuf,
    /// Directory for Parquet exports, absolute or relative to this YAML file. Defaults to exports inside data_dir.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    export_dir: Option<PathBuf>,
    /// Read-only root for CREATE EXTERNAL TABLE, relative to this YAML file or absolute.
    /// Must be separate from data_dir and export_dir. Omit to disable external file access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1))]
    external_dir: Option<PathBuf>,
    /// Applied entries between automatic checkpoints.
    #[serde(default = "checkpoint_interval")]
    #[schemars(range(min = 1))]
    checkpoint_interval: u64,
    /// Log entries retained after a checkpoint.
    #[serde(default = "retention")]
    retained_logs: u64,
    /// Maximum checkpoint interval in seconds.
    #[serde(default = "checkpoint_seconds")]
    #[schemars(range(min = 1, max = 86400))]
    checkpoint_seconds: u64,
    /// Combined outgoing snapshot bandwidth in bytes per second.
    #[serde(default = "snapshot_rate")]
    #[schemars(range(min = 262144, max = 1073741824))]
    snapshot_bytes_per_second: u64,
    /// Interval between segment integrity scans, in seconds.
    #[serde(default = "scrub_seconds")]
    #[schemars(range(min = 1, max = 604800))]
    scrub_seconds: u64,
    /// Checks of the Parquet files at startup. full verifies the checksum of every file first.
    /// quick checks only that table files exist with the expected size, and verifies checksums
    /// in the background. Queries could return damaged data until then.
    #[serde(default)]
    startup_verification: StartupVerification,
    /// Memory in bytes for the key index of time series on this node, 1 GiB by default. Before
    /// the index reaches it, the oldest rows move to files that are searched without the index.
    /// Allow about 250 bytes for each recent point. Members of a cluster can use different values.
    #[serde(default = "index_memory")]
    #[schemars(range(min = 1048576, max = 1099511627776u64))]
    index_memory_bytes: u64,
    /// Memory in bytes for the keys and indexes of ordinary tables on this node. New rows are
    /// refused beyond it, while updates and deletes still work. 0 by default for no limit. A
    /// majority cluster applies the value of its leader, so use the same one on all nodes.
    #[serde(default)]
    #[schemars(range(max = 1099511627776u64))]
    table_memory_bytes: u64,
}

fn min_password_length() -> usize {
    crate::auth::TOKEN_LENGTH
}
fn is_default_length(n: &usize) -> bool {
    *n == min_password_length()
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Security {
    /// Passwordless reads from listed private IPv4 networks for standalone, local-pair,
    /// local-active-active or lan-read-test.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    anonymous_read_access: Option<AnonymousAccess>,
    /// Passwordless Line Protocol writes to `/write` on the HTTP listener from explicit
    /// private IPv4 networks. Test only, on standalone, the active member of a local-pair,
    /// or either local-active-active writer subject to table eligibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    anonymous_write_access: Option<AnonymousAccess>,
    /// Public and peer TLS files, resolved relative to this YAML file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tls: Option<Tls>,
    /// Account logins from listed private IPv4 networks without TLS, on standalone only.
    /// Requires accounts. Passwords and data travel unencrypted, so use a trusted network.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    password_access: Option<PasswordAccess>,
    /// Shortest accepted password in bytes for accounts with a hash from monsterdb password.
    /// Token digests always need 32 bytes. Short passwords are easy to guess.
    #[serde(
        default = "min_password_length",
        skip_serializing_if = "is_default_length"
    )]
    #[schemars(range(min = 1, max = 1024))]
    min_password_length: usize,
    /// Access token digests or password hashes and database grants for secure profiles, or for standalone
    /// with password_access.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    accounts: Vec<Account>,
    /// Enable fault injection in instrumented test builds only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    test_controls: bool,
}

impl Default for Security {
    fn default() -> Self {
        Self {
            anonymous_read_access: None,
            anonymous_write_access: None,
            password_access: None,
            min_password_length: min_password_length(),
            tls: None,
            accounts: Vec::new(),
            test_controls: false,
        }
    }
}
impl Security {
    fn is_empty(&self) -> bool {
        self.accounts.is_empty()
            && self.tls.is_none()
            && self.anonymous_read_access.is_none()
            && self.anonymous_write_access.is_none()
            && self.password_access.is_none()
            && is_default_length(&self.min_password_length)
            && !self.test_controls
    }
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct PairConfig {
    /// Wait for durable replication before allowing degraded writes.
    #[serde(default = "ack_timeout")]
    #[schemars(range(min = 100, max = 60000))]
    ack_timeout_ms: u64,
    /// Reject writes unless both nodes are in sync, and never report success with one copy.
    /// Both nodes must agree.
    #[serde(default)]
    require_two_copies: bool,
}
fn ack_timeout() -> u64 {
    2000
}

impl NodeFile {
    pub fn standalone(database: &str, port: u16) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=65532).contains(&port),
            "base port must leave room for all four listeners"
        );
        let p = Peer::from_raft((std::net::Ipv4Addr::LOCALHOST, port + 2).into())?;
        Ok(Self {
            profile: Profile::Standalone,
            database: database.into(),
            cluster: Cluster {
                cluster_id: format!("local-{}", uuid::Uuid::new_v4()),
                node_id: 1,
                pair: None,
                active_active: None,
                election: None,
                voters: vec![p.raft],
                peers: BTreeMap::new(),
            },
            network: Network {
                http: p.http,
                postgres: p.postgres,
                raft: p.raft,
                admin: p.admin,
                bind_address: None,
                advertise_address: None,
            },
            storage: Storage {
                data_dir: "data".into(),
                export_dir: None,
                external_dir: None,
                checkpoint_interval: checkpoint_interval(),
                retained_logs: retention(),
                checkpoint_seconds: checkpoint_seconds(),
                snapshot_bytes_per_second: snapshot_rate(),
                scrub_seconds: scrub_seconds(),
                startup_verification: StartupVerification::default(),
                index_memory_bytes: index_memory(),
                table_memory_bytes: 0,
            },
            security: Security::default(),
            graphql: Graphql::default(),
            mcp: None,
            query_log: QueryLogging::default(),
        })
    }

    pub fn schema() -> anyhow::Result<String> {
        Ok(serde_json::to_string_pretty(&schemars::schema_for!(NodeFile))? + "\n")
    }

    pub fn yaml(&self) -> anyhow::Result<String> {
        Ok(serde_yaml_ng::to_string(self)?)
    }

    pub(super) fn read(path: &Path) -> anyhow::Result<Self> {
        use anyhow::Context;
        anyhow::ensure!(
            matches!(
                path.extension().and_then(|s| s.to_str()),
                Some("yaml" | "yml")
            ),
            "expected a .yaml or .yml node configuration"
        );
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let text = text.trim_start_matches('\u{feff}');
        // YAML parsers also accept JSON. Require a block mapping at the root.
        let first = text
            .lines()
            .map(str::trim_start)
            .find(|l| !l.is_empty() && !l.starts_with(['#', '%']) && *l != "---")
            .unwrap_or_default();
        anyhow::ensure!(
            !first
                .trim_start_matches("---")
                .trim_start()
                .starts_with(['{', '[']),
            "expected a YAML block mapping, not a JSON or flow document"
        );
        let file: Self = serde_yaml_ng::from_str(text)
            .with_context(|| format!("invalid YAML in {}", path.display()))?;
        anyhow::ensure!(
            !file.storage.data_dir.as_os_str().is_empty(),
            "storage.data_dir cannot be empty"
        );
        anyhow::ensure!(
            file.storage
                .export_dir
                .as_ref()
                .is_none_or(|dir| !dir.as_os_str().is_empty()),
            "storage.export_dir cannot be empty"
        );
        anyhow::ensure!(
            file.storage
                .external_dir
                .as_ref()
                .is_none_or(|dir| !dir.as_os_str().is_empty()),
            "storage.external_dir cannot be empty"
        );
        Ok(file)
    }
}

impl From<NodeFile> for Config {
    fn from(file: NodeFile) -> Self {
        let NodeFile {
            profile,
            database,
            cluster,
            network,
            storage,
            security,
            graphql,
            mcp,
            query_log,
        } = file;
        let Cluster {
            pair,
            active_active,
            election,
            cluster_id,
            node_id,
            voters,
            peers,
        } = cluster;
        let Network {
            http,
            postgres,
            raft,
            admin,
            bind_address,
            advertise_address,
        } = network;
        let Storage {
            data_dir,
            export_dir,
            external_dir,
            checkpoint_interval,
            retained_logs,
            checkpoint_seconds,
            snapshot_bytes_per_second,
            scrub_seconds,
            startup_verification,
            index_memory_bytes,
            table_memory_bytes,
        } = storage;
        let Security {
            anonymous_read_access,
            anonymous_write_access,
            password_access,
            min_password_length,
            tls,
            accounts,
            test_controls,
        } = security;
        Self {
            profile: match profile {
                Profile::Standalone => "standalone",
                Profile::SecureStandalone => "secure-standalone",
                Profile::LocalPair => "local-pair",
                Profile::SecurePair => "secure-pair",
                Profile::LocalActiveActive => "local-active-active",
                Profile::SecureActiveActive => "secure-active-active",
                Profile::LocalTest => "local-test",
                Profile::LanReadTest => "lan-read-test",
                Profile::Secure => "secure",
            }
            .into(),
            pair_two_copies: pair.as_ref().is_some_and(|p| p.require_two_copies),
            pair_timeout: pair.map(|p| p.ack_timeout_ms),
            active_active,
            election: election.unwrap_or_default(),
            database,
            graphql,
            mcp,
            query_log,
            cluster_id,
            node_id,
            voters,
            peers,
            http,
            postgres,
            raft,
            admin,
            bind_address,
            advertise_address,
            data_dir,
            export_dir,
            external_dir,
            checkpoint_interval,
            retained_logs,
            checkpoint_seconds,
            snapshot_bytes_per_second,
            scrub_seconds,
            startup_verification,
            index_memory_bytes,
            table_memory_bytes,
            anonymous_read_access,
            anonymous_write_access,
            password_access,
            min_password_length,
            tls,
            accounts,
            test_controls,
        }
    }
}
