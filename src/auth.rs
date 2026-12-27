//! Account credentials are generated access tokens or passwords hashed with Argon2id.
//! Local test mode is constrained to loopback. Anonymous grants are scoped to one database.
//! Standalone can accept the same credentials from listed LAN clients without TLS.
use crate::{
    config::{Access, Account, Config},
    error::{Error, Result},
    password,
    storage::hex,
};
use axum::http::{HeaderMap, header::AUTHORIZATION};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Identity {
    pub id: String,
    pub role: Access,
    pub databases: Vec<String>,
}
impl Identity {
    pub fn anonymous_read_access(cfg: &Config) -> Result<Self> {
        let lan = cfg
            .anonymous_read_access
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        Ok(Self {
            id: cfg.database.clone(),
            role: Access::Reader,
            databases: vec![lan.database.clone()],
        })
    }
    pub fn anonymous_write_access(cfg: &Config) -> Result<Self> {
        let lan = cfg
            .anonymous_write_access
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        Ok(Self {
            id: format!("{}:anonymous-writer", cfg.database),
            role: Access::Writer,
            databases: vec![lan.database.clone()],
        })
    }
    pub fn admin(&self) -> bool {
        self.role == Access::Admin
    }
    pub fn cluster_admin(&self) -> bool {
        self.admin() && self.databases.is_empty()
    }
    pub fn can_write(&self) -> bool {
        matches!(self.role, Access::Writer | Access::Admin)
    }
    pub fn can_read(&self) -> bool {
        self.role != Access::Monitor
    }
    pub fn visible(&self, db: &str) -> bool {
        self.databases.iter().any(|d| d == db) || self.cluster_admin()
    }
    pub fn check(&self, db: &str) -> Result<()> {
        if self.can_read() && self.visible(db) {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
    pub fn permissions(&self) -> Vec<&'static str> {
        let mut p = vec!["MONITOR"];
        if self.can_read() {
            p.extend(["CATALOG_READ", "DATA_READ"])
        }
        if self.can_write() {
            p.push("DATA_WRITE")
        }
        if self.admin() {
            p.extend([
                "CATALOG_WRITE",
                "CATALOG_DROP",
                "QUERY_ADMIN",
                "DATA_EXPORT",
            ])
        }
        if self.cluster_admin() {
            p.extend(["CONFIG_READ", "CONFIG_WRITE"])
        }
        p
    }
}
pub fn token_hash(token: &[u8]) -> String {
    hex(&Sha256::digest(token))
}
pub fn generate() -> (String, String) {
    let token = format!(
        "mdb_{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let hash = token_hash(token.as_bytes());
    (token, hash)
}
/// Shortest secret accepted for a SHA-256 digest, and the default for passwords.
pub const TOKEN_LENGTH: usize = 32;
fn denied() -> Error {
    Error::new("28000", "invalid credentials")
}
/// Local profiles trust the caller. Only use this for loopback peers or secure profiles.
pub async fn login(cfg: &Config, user: Option<&str>, secret: &[u8]) -> Result<Identity> {
    if cfg.local() {
        if user.is_some_and(|s| s != cfg.database) {
            return Err(denied());
        }
        return Ok(Identity {
            id: cfg.database.clone(),
            role: Access::Admin,
            databases: vec![],
        });
    }
    account(cfg, user, secret).await
}
impl From<&Account> for Identity {
    fn from(a: &Account) -> Self {
        Self {
            id: a.id.clone(),
            role: a.role.clone(),
            databases: a.databases.clone(),
        }
    }
}
/// Verify a configured account, whatever the profile. A password needs the account
/// name. A token is unique and identifies its account on its own.
pub async fn account(cfg: &Config, user: Option<&str>, secret: &[u8]) -> Result<Identity> {
    if secret.len() > 1024 {
        return Err(denied());
    }
    let named = user.and_then(|u| cfg.accounts.iter().find(|a| a.id == u));
    let hashed = named.filter(|a| password::is_hash(&a.token_hash));
    let minimum = if hashed.is_some() {
        cfg.min_password_length
    } else {
        TOKEN_LENGTH
    };
    if secret.len() < minimum {
        if let Some(a) = named {
            tracing::warn!(
                account = %a.id,
                "login rejected, the password is shorter than {minimum} bytes. Shorter passwords need security.min_password_length and a hash from monsterdb password"
            );
        }
        return Err(denied());
    }
    if let Some(a) = hashed {
        password::verify(&a.id, &a.token_hash, secret).await?;
        return Ok(a.into());
    }
    let actual = token_hash(secret);
    cfg.accounts
        .iter()
        .find(|a| {
            bool::from(actual.as_bytes().ct_eq(a.token_hash.as_bytes()))
                && user.is_none_or(|u| u == a.id)
        })
        .map(Identity::from)
        .ok_or_else(denied)
}
pub async fn authenticate(cfg: &Config, h: &HeaderMap) -> Result<Identity> {
    if cfg.local() {
        return login(cfg, None, &[]).await;
    }
    authenticate_account(cfg, h).await
}
/// Verify the Authorization header against the configured accounts, whatever the profile.
pub async fn authenticate_account(cfg: &Config, h: &HeaderMap) -> Result<Identity> {
    let unauthorized = || Error::new("28000", "authentication required");
    let header = h
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(unauthorized)?;
    let (scheme, credential) = header.split_once(' ').ok_or_else(unauthorized)?;
    if scheme.eq_ignore_ascii_case("Bearer") || scheme.eq_ignore_ascii_case("Token") {
        return account(cfg, None, credential.as_bytes()).await;
    }
    if scheme.eq_ignore_ascii_case("Basic") {
        let bytes = STANDARD.decode(credential).map_err(|_| unauthorized())?;
        let (user, secret) = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|s| s.split_once(':'))
            .ok_or_else(unauthorized)?;
        return account(cfg, Some(user), secret.as_bytes()).await;
    }
    Err(unauthorized())
}
