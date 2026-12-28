//! The MCP listener has its own credentials, bind address and trust policy.
use crate::{
    config::Config,
    error::{Error, Result},
    schema::validate_name,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};

#[derive(Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Mcp {
    /// Explicit opt-in. A disabled listener registers no HTTP routes.
    pub enabled: bool,
    /// Dedicated address, independent of network.bind_address. Remote clients require TLS unless private LAN HTTP is explicitly enabled.
    pub listen: SocketAddr,
    /// Accept plaintext bearer tokens over HTTP on a private IPv4 LAN. Requires allowed_cidrs and token authentication.
    #[serde(default)]
    pub allow_insecure_http: bool,
    /// Private IPv4 client networks for allow_insecure_http only. Use /32 for one host.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(with = "Vec<String>", length(min = 1))]
    pub allowed_cidrs: Vec<ipnet::Ipv4Net>,
    /// Optional exact server names or IPs without ports. Omit or leave empty to use the OS hostname and local listener addresses. Loopback uses localhost and the bound IP.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_hosts: Vec<String>,
    /// Optional exact HTTPS browser origins. Never allowed with anonymous access.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    #[serde(default)]
    pub tls: Option<McpTls>,
    /// Allow granted writes without confirmation. Required for any change scope, including remote grants.
    #[serde(default)]
    pub auto_approve: bool,
    pub auth: McpAuth,
}

#[derive(Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct McpTls {
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
}

#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Deserialize, Serialize, JsonSchema,
)]
pub enum Scope {
    #[serde(rename = "monitor")]
    Monitor,
    #[serde(rename = "catalog.read")]
    CatalogRead,
    #[serde(rename = "data.read")]
    Read,
    #[serde(rename = "data.write")]
    Write,
    #[serde(rename = "catalog.write")]
    Ddl,
    #[serde(rename = "catalog.drop")]
    Drop,
    #[serde(rename = "database.create")]
    CreateDatabase,
    #[serde(rename = "database.drop")]
    DropDatabase,
}
impl Scope {
    pub fn changes(self) -> bool {
        matches!(
            self,
            Self::Write | Self::Ddl | Self::Drop | Self::CreateDatabase | Self::DropDatabase
        )
    }
}
fn reader() -> Vec<Scope> {
    vec![Scope::CatalogRead, Scope::Read]
}

#[derive(Clone, Deserialize, Serialize, JsonSchema)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum McpAuth {
    /// Local development only. No implicit administrator privileges.
    None {
        databases: Vec<String>,
        #[serde(default = "reader")]
        scopes: Vec<Scope>,
    },
    Token {
        tokens: Vec<McpToken>,
    },
    /// One external OpenID Connect issuer with signed JWT access tokens.
    Oauth {
        issuer: String,
        resource: String,
        /// Optional private CA certificate for the issuer, relative to this YAML file.
        #[serde(default)]
        ca_file: Option<PathBuf>,
        grants: Vec<OAuthGrant>,
    },
}

#[derive(Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct McpToken {
    pub id: String,
    #[schemars(regex(pattern = r"^[a-f0-9]{64}$"))]
    pub token_hash: String,
    #[serde(default)]
    pub databases: Vec<String>,
    #[serde(default = "reader")]
    pub scopes: Vec<Scope>,
    /// Explicit names that may be created or dropped from the granted databases.
    #[serde(default)]
    pub database_targets: Vec<String>,
}

#[derive(Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OAuthGrant {
    /// Exact external OAuth scope, matched as a word.
    pub scope: String,
    #[serde(default)]
    pub databases: Vec<String>,
    pub scopes: Vec<Scope>,
    #[serde(default)]
    pub database_targets: Vec<String>,
}

fn invalid(s: &str) -> Error {
    Error::invalid(format!("mcp: {s}"))
}

fn check_grant(
    auto_approve: bool,
    dbs: &[String],
    scopes: &[Scope],
    targets: &[String],
) -> Result<()> {
    for name in dbs.iter().chain(targets) {
        validate_name(name)?;
    }
    if scopes.is_empty() || (dbs.is_empty() && scopes.iter().any(|s| *s != Scope::Monitor)) {
        return Err(invalid("grant explicit scopes and database names"));
    }
    if scopes.contains(&Scope::Read) && !scopes.contains(&Scope::CatalogRead) {
        return Err(invalid("data.read requires catalog.read"));
    }
    if scopes.iter().any(|s| s.changes()) && !scopes.contains(&Scope::Read) {
        return Err(invalid("change scopes require data.read"));
    }
    if scopes.iter().any(|s| s.changes()) && !auto_approve {
        return Err(invalid("change scopes require mcp.auto_approve: true"));
    }
    let lifecycle =
        scopes.contains(&Scope::CreateDatabase) || scopes.contains(&Scope::DropDatabase);
    if lifecycle == targets.is_empty() {
        return Err(invalid(
            "database.create/drop require explicit database_targets and vice versa",
        ));
    }
    Ok(())
}

pub fn https(s: &str) -> Result<reqwest::Url> {
    let bad = || invalid("expected absolute HTTPS URL without user info, query or fragment");
    let url = reqwest::Url::parse(s).map_err(|_| bad())?;
    if s.contains('*')
        || url.scheme() != "https"
        || !url.has_host()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(bad());
    }
    Ok(url)
}

/// Snapshot trusted names at startup. Never resolve a client-supplied Host via DNS.
pub(super) struct HostPolicy {
    names: Vec<String>,
    addresses: BTreeSet<IpAddr>,
    accept_destination: bool,
}

impl HostPolicy {
    pub(super) fn allows(&self, host: &str, destination: Option<IpAddr>) -> bool {
        let literal = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        if let Ok(ip) = literal.parse::<IpAddr>() {
            return self.addresses.contains(&ip)
                || (self.accept_destination && Some(ip) == destination);
        }
        self.names
            .iter()
            .any(|name| name.eq_ignore_ascii_case(host))
    }
}

impl Mcp {
    pub fn resolve_paths(&mut self, base: &Path) {
        if let Some(tls) = &mut self.tls {
            tls.cert_file = base.join(&tls.cert_file);
            tls.key_file = base.join(&tls.key_file);
        }
        if let McpAuth::Oauth {
            ca_file: Some(p), ..
        } = &mut self.auth
        {
            *p = base.join(&*p);
        }
    }
    pub fn server_tls(&self) -> anyhow::Result<Option<axum_server::tls_rustls::RustlsConfig>> {
        self.tls
            .as_ref()
            .map(|t| {
                let tls = crate::tls::server(&t.cert_file, &t.key_file, None)?;
                Ok(axum_server::tls_rustls::RustlsConfig::from_config(
                    std::sync::Arc::new(tls),
                ))
            })
            .transpose()
    }
    pub fn check_files(&self) -> anyhow::Result<()> {
        if self.enabled {
            self.server_tls()?;
            if let McpAuth::Oauth {
                ca_file: Some(path),
                ..
            } = &self.auth
            {
                reqwest::Certificate::from_pem(&std::fs::read(path)?)?;
            }
        }
        Ok(())
    }
    pub(super) fn host_policy(&self) -> HostPolicy {
        let bind = self.listen.ip();
        let automatic = self.allowed_hosts.is_empty();
        let mut policy = HostPolicy {
            names: Vec::new(),
            addresses: BTreeSet::new(),
            accept_destination: automatic && bind.is_unspecified(),
        };
        if !bind.is_unspecified() {
            policy.addresses.insert(bind);
        }
        if bind.is_loopback() {
            policy.names.push("localhost".into());
        }
        if !automatic {
            for entry in &self.allowed_hosts {
                if let Ok(ip) = entry.parse::<IpAddr>() {
                    policy.addresses.insert(ip);
                } else {
                    policy.names.push(entry.clone());
                }
            }
            return policy;
        }
        if !bind.is_loopback() {
            policy.names.extend(sysinfo::System::host_name());
        }
        if bind.is_unspecified() {
            let interfaces = sysinfo::Networks::new_with_refreshed_list();
            policy.addresses.extend(
                interfaces
                    .values()
                    .flat_map(|interface| interface.ip_networks())
                    .map(|network| network.addr)
                    .filter(|ip| !ip.is_unspecified() && ip.is_ipv4() == bind.is_ipv4()),
            );
        }
        policy
    }
    pub fn validate(&self, node: &Config) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.listen.port() == 0
            || node
                .listeners()
                .addresses()
                .iter()
                .any(|a| a.port() == self.listen.port())
        {
            return Err(invalid("choose a separate nonzero port"));
        }
        let local = self.listen.ip().is_loopback();

        if self.allow_insecure_http {
            if self.tls.is_some() || !matches!(self.auth, McpAuth::Token { .. }) {
                return Err(invalid(
                    "allow_insecure_http requires token mode without TLS",
                ));
            }
            if !matches!(self.listen.ip(), std::net::IpAddr::V4(ip) if ip.is_private() || ip.is_unspecified())
            {
                return Err(invalid(
                    "allow_insecure_http requires a private IPv4 listener or 0.0.0.0",
                ));
            }
            if !crate::config::valid_lan_networks(&self.allowed_cidrs) {
                return Err(invalid(
                    "allow_insecure_http requires allowed_cidrs with one or more private IPv4 networks with zero host bits",
                ));
            }
        } else if !self.allowed_cidrs.is_empty() {
            return Err(invalid("allowed_cidrs requires allow_insecure_http"));
        } else if !local && self.tls.is_none() {
            return Err(invalid("non-loopback listeners require TLS"));
        }
        for host in &self.allowed_hosts {
            if host.parse::<IpAddr>().is_ok() {
                continue;
            }
            if host.len() > 253
                || host.split('.').any(|p| {
                    p.is_empty()
                        || p.len() > 63
                        || p.starts_with('-')
                        || p.ends_with('-')
                        || !p.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
                })
            {
                return Err(invalid(
                    "allowed_hosts needs exact names or IP addresses without ports, schemes or wildcards",
                ));
            }
        }
        for origin in &self.allowed_origins {
            if https(origin)?.origin().ascii_serialization() != *origin || self.tls.is_none() {
                return Err(invalid(
                    "allowed_origins requires exact HTTPS origins and TLS",
                ));
            }
        }
        let mut digests: BTreeSet<_> = node.accounts.iter().map(|a| a.token_hash.clone()).collect();
        let mut check_hash = |s: &str| -> Result<()> {
            if s.len() != 64
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
                || !digests.insert(s.to_owned())
            {
                return Err(invalid(
                    "use distinct lowercase SHA-256 token digests from monsterdb token",
                ));
            }
            Ok(())
        };
        let mut ids = BTreeSet::new();
        match &self.auth {
            McpAuth::None { databases, scopes } => {
                if !node.local()
                    || !local
                    || !self.allowed_origins.is_empty()
                    || !self.allowed_hosts.is_empty()
                {
                    return Err(invalid(
                        "anonymous access requires loopback on a local profile, without origin or host overrides",
                    ));
                }
                check_grant(self.auto_approve, databases, scopes, &[])?;
            }
            McpAuth::Token { tokens } => {
                if tokens.is_empty() {
                    return Err(invalid("at least one token is required"));
                }
                for t in tokens {
                    validate_name(&t.id)?;
                    if !ids.insert(&t.id) {
                        return Err(invalid("duplicate token ID"));
                    }
                    check_hash(&t.token_hash)?;
                    check_grant(
                        self.auto_approve,
                        &t.databases,
                        &t.scopes,
                        &t.database_targets,
                    )?;
                }
            }
            McpAuth::Oauth {
                issuer,
                resource,
                grants,
                ..
            } => {
                https(issuer)?;
                let u = https(resource)?;
                if self.tls.is_none()
                    || u.path() != "/mcp"
                    || u.as_str() != resource
                    || !self
                        .host_policy()
                        .allows(u.host_str().unwrap_or_default(), None)
                    || u.port_or_known_default() != Some(self.listen.port())
                {
                    return Err(invalid(
                        "OAuth requires TLS and a canonical HTTPS resource at this listener's /mcp",
                    ));
                }
                if grants.is_empty() {
                    return Err(invalid("missing OAuth grants"));
                }
                for g in grants {
                    if g.scope.is_empty()
                        || !g
                            .scope
                            .bytes()
                            .all(|b| matches!(b,0x21|0x23..=0x5b|0x5d..=0x7e))
                        || !ids.insert(&g.scope)
                    {
                        return Err(invalid("expected distinct OAuth scope names"));
                    }
                    check_grant(
                        self.auto_approve,
                        &g.databases,
                        &g.scopes,
                        &g.database_targets,
                    )?;
                }
            }
        }
        Ok(())
    }
}
