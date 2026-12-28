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
    net::SocketAddr,
    path::{Path, PathBuf},
};

#[derive(Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Mcp {
    /// Explicit opt-in. A disabled listener registers no HTTP routes.
    pub enabled: bool,
    /// Dedicated address, independent of network.bind_address. Remote clients require TLS.
    pub listen: SocketAddr,
    /// Exact DNS names (no port). Also accept the bound address and localhost on loopback.
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    /// Optional exact HTTPS browser origins. Never allowed with anonymous access.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    #[serde(default)]
    pub tls: Option<McpTls>,
    /// Independent digest from monsterdb token for human review on the management port.
    /// Required for any grant that can change data or schema.
    #[serde(default)]
    #[schemars(regex(pattern = r"^[a-f0-9]{64}$"))]
    pub approval_token_hash: Option<String>,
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
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Automatic {
    /// Only INSERT ... VALUES into an ordinary table with an explicit primary key.
    Insert,
    /// Only a new SQL view. Never replacement or automatic publication as an Influx name.
    CreateView,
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
    #[serde(default)]
    pub preauthorize: Vec<Automatic>,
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
    #[serde(default)]
    pub preauthorize: Vec<Automatic>,
}

fn invalid(s: &str) -> Error {
    Error::invalid(format!("mcp: {s}"))
}

fn check_grant(
    dbs: &[String],
    scopes: &[Scope],
    targets: &[String],
    auto: &[Automatic],
    reviewer: bool,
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
    if scopes.iter().any(|s| s.changes()) && !(reviewer && scopes.contains(&Scope::Read)) {
        return Err(invalid(
            "change scopes require data.read and a separate approval_token_hash",
        ));
    }
    let lifecycle =
        scopes.contains(&Scope::CreateDatabase) || scopes.contains(&Scope::DropDatabase);
    if lifecycle == targets.is_empty() {
        return Err(invalid(
            "database.create/drop require explicit database_targets and vice versa",
        ));
    }
    if auto.contains(&Automatic::Insert) && !scopes.contains(&Scope::Write)
        || auto.contains(&Automatic::CreateView) && !scopes.contains(&Scope::Ddl)
    {
        return Err(invalid("preauthorize requires corresponding change scope"));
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
    pub fn host_allowed(&self, host: &str) -> bool {
        let ip = self.listen.ip();
        (ip.is_loopback() && host.eq_ignore_ascii_case("localhost"))
            || (!ip.is_unspecified()
                && host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() == Ok(ip))
            || self
                .allowed_hosts
                .iter()
                .any(|h| h.eq_ignore_ascii_case(host))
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
        if !local && self.tls.is_none() {
            return Err(invalid("non-loopback listeners require TLS"));
        }
        if self.listen.ip().is_unspecified() && self.allowed_hosts.is_empty() {
            return Err(invalid("wildcard listeners require explicit allowed_hosts"));
        }
        for host in &self.allowed_hosts {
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
                    "allowed_hosts needs exact names without ports, schemes or wildcards",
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
        let reviewer = self.approval_token_hash.is_some();
        if let Some(hash) = &self.approval_token_hash {
            check_hash(hash)?;
        }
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
                check_grant(databases, scopes, &[], &[], reviewer)?;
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
                        &t.databases,
                        &t.scopes,
                        &t.database_targets,
                        &t.preauthorize,
                        reviewer,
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
                    || !self.host_allowed(u.host_str().unwrap_or_default())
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
                        &g.databases,
                        &g.scopes,
                        &g.database_targets,
                        &g.preauthorize,
                        reviewer,
                    )?;
                }
            }
        }
        Ok(())
    }
}
