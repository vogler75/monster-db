//! Credentials terminate here. Only a scoped MonsterDB identity enters the engine.
use super::config::{Automatic, McpAuth, OAuthGrant, Scope, https};
use crate::{
    auth::{Identity, token_hash},
    config::Access,
    error::{Error, Result},
};
use axum::http::{HeaderMap, header::AUTHORIZATION};
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    jwk::{JwkSet, KeyAlgorithm, KeyOperations, PublicKeyUse},
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;

#[derive(Clone, Default)]
pub struct Principal {
    pub id: String,
    /// Only returned to the separately authenticated operator. The engine
    /// identity and audit log use the stable pseudonymous ID above.
    pub(super) requester: super::J,
    pub monitor: bool,
    pub grants: BTreeMap<String, BTreeSet<Scope>>,
    pub(super) automatic: BTreeMap<String, BTreeSet<Automatic>>,
    pub(super) lifecycle: BTreeSet<(String, Scope, String)>,
}
impl Principal {
    fn new(namespace: &str, name: &str) -> Self {
        // Reserved prefix cannot collide with SQL or management accounts.
        Self {
            id: format!("__mdb_mcp_{namespace}_{}", token_hash(name.as_bytes())),
            requester: serde_json::json!({"mode":namespace,"id":name}),
            ..Default::default()
        }
    }
    pub(super) fn grant(
        &mut self,
        dbs: &[String],
        scopes: &[Scope],
        auto: &[Automatic],
        targets: &[String],
    ) {
        self.monitor |= scopes.contains(&Scope::Monitor);
        for db in dbs {
            self.grants.entry(db.clone()).or_default().extend(scopes);
            self.automatic.entry(db.clone()).or_default().extend(auto);
            for &scope in scopes {
                if matches!(scope, Scope::CreateDatabase | Scope::DropDatabase) {
                    for target in targets {
                        self.lifecycle.insert((db.clone(), scope, target.clone()));
                    }
                }
            }
        }
    }
    pub fn allows(&self, db: &str, scope: Scope) -> bool {
        self.grants.get(db).is_some_and(|s| s.contains(&scope))
    }
    pub fn automatic(&self, db: &str, op: Automatic) -> bool {
        self.automatic.get(db).is_some_and(|s| s.contains(&op))
    }
    pub fn any(&self, scope: Scope) -> bool {
        self.grants.values().any(|s| s.contains(&scope))
    }
    pub fn changes(&self) -> bool {
        self.grants.values().flatten().any(|s| s.changes())
    }
    pub fn reader(&self, db: &str, scope: Scope) -> Result<Identity> {
        if !self.allows(db, scope) {
            return Err(Error::forbidden());
        }
        Ok(Identity {
            id: self.id.clone(),
            role: Access::Reader,
            databases: vec![db.to_owned()],
        })
    }
    pub fn writer(&self, db: &str, scope: Scope, target: &str) -> Result<Identity> {
        let mut id = self.reader(db, scope)?;
        if !scope.changes() {
            return Err(Error::forbidden());
        }
        if matches!(scope, Scope::CreateDatabase | Scope::DropDatabase) {
            if !self
                .lifecycle
                .contains(&(db.to_owned(), scope, target.to_owned()))
            {
                return Err(Error::forbidden());
            }
            id.databases.push(target.to_owned());
        }
        id.role = if scope == Scope::Write {
            Access::Writer
        } else {
            Access::Admin
        };
        Ok(id)
    }
}

pub fn bearer(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let (scheme, s) = values.next()?.to_str().ok()?.split_once(' ')?;
    (values.next().is_none()
        && scheme.eq_ignore_ascii_case("bearer")
        && !s.is_empty()
        && s.len() <= 16384)
        .then_some(s)
}
pub fn matches_digest(secret: &str, hash: &str) -> bool {
    (32..=1024).contains(&secret.len())
        && bool::from(
            token_hash(secret.as_bytes())
                .as_bytes()
                .ct_eq(hash.as_bytes()),
        )
}

pub struct Auth {
    pub policy: McpAuth,
    oauth: Option<OAuth>,
}
impl Auth {
    pub fn new(policy: McpAuth) -> anyhow::Result<Self> {
        let oauth = if let McpAuth::Oauth { ca_file, .. } = &policy {
            let mut client = reqwest::Client::builder()
                .no_proxy()
                .https_only(true)
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5));
            if let Some(path) = ca_file {
                client = client
                    .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(path)?)?);
            }
            Some(OAuth {
                client: client.build()?,
                keys: Mutex::default(),
            })
        } else {
            None
        };
        Ok(Self { policy, oauth })
    }
    pub async fn login(&self, h: &HeaderMap) -> Result<Principal> {
        let token = || bearer(h).ok_or_else(denied);
        match &self.policy {
            McpAuth::None { databases, scopes } => {
                let mut p = Principal::new("local", "anonymous");
                p.grant(databases, scopes, &[], &[]);
                Ok(p)
            }
            McpAuth::Token { tokens } => {
                let s = token()?;
                let t = tokens
                    .iter()
                    .find(|t| matches_digest(s, &t.token_hash))
                    .ok_or_else(denied)?;
                let mut p = Principal::new("token", &t.id);
                p.grant(
                    &t.databases,
                    &t.scopes,
                    &t.preauthorize,
                    &t.database_targets,
                );
                Ok(p)
            }
            McpAuth::Oauth {
                issuer,
                resource,
                grants,
                ..
            } => {
                self.oauth
                    .as_ref()
                    .ok_or_else(denied)?
                    .verify(issuer, resource, grants, token()?)
                    .await
            }
        }
    }
}
fn denied() -> Error {
    Error::new("28000", "invalid or missing MCP access token")
}

#[derive(Default)]
struct Cache {
    fetched: Option<Instant>,
    attempted: Option<Instant>,
    keys: Option<Arc<JwkSet>>,
}
struct OAuth {
    client: reqwest::Client,
    keys: Mutex<Cache>,
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    jwks_uri: String,
}
#[derive(Deserialize)]
struct Claims {
    sub: String,
    #[serde(default)]
    scope: String,
    exp: u64,
    iat: u64,
}

impl OAuth {
    async fn fetch<T: serde::de::DeserializeOwned>(&self, url: &str) -> Result<T> {
        let mut res = self.client.get(url).send().await.map_err(|_| denied())?;
        if !res.status().is_success() {
            return Err(denied());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(|_| denied())? {
            if bytes.len() + chunk.len() > 256 << 10 {
                return Err(denied());
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(|_| denied())
    }
    async fn keys(&self, issuer: &str, kid: &str) -> Result<Arc<JwkSet>> {
        // Single-flight discovery with a bounded refresh rate, including unknown kids.
        let mut c = self.keys.lock().await;
        if let Some(set) = &c.keys
            && c.fetched
                .is_some_and(|t| t.elapsed() < Duration::from_secs(300))
            && set.find(kid).is_some()
        {
            return Ok(set.clone());
        }
        if c.attempted
            .is_some_and(|t| t.elapsed() < Duration::from_secs(2))
        {
            return Err(denied());
        }
        c.attempted = Some(Instant::now());
        let meta: Discovery = self
            .fetch(&format!(
                "{}/.well-known/openid-configuration",
                issuer.trim_end_matches('/')
            ))
            .await?;
        if meta.issuer != issuer
            || https(&meta.jwks_uri).map_err(|_| denied())?.origin() != https(issuer)?.origin()
        {
            return Err(denied());
        }
        let set: Arc<JwkSet> = Arc::new(self.fetch(&meta.jwks_uri).await?);
        c.fetched = Some(Instant::now());
        c.keys = Some(set.clone());
        Ok(set)
    }
    async fn verify(
        &self,
        issuer: &str,
        resource: &str,
        grants: &[OAuthGrant],
        token: &str,
    ) -> Result<Principal> {
        let head = decode_header(token).map_err(|_| denied())?;
        if !head.typ.as_ref().is_some_and(|t| {
            t.eq_ignore_ascii_case("at+jwt") || t.eq_ignore_ascii_case("application/at+jwt")
        }) {
            return Err(denied());
        }
        let alg = match head.alg {
            Algorithm::RS256 => KeyAlgorithm::RS256,
            Algorithm::ES256 => KeyAlgorithm::ES256,
            _ => return Err(denied()),
        };
        let kid = head
            .kid
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .ok_or_else(denied)?;
        let set = self.keys(issuer, &kid).await?;
        let key = set.find(&kid).ok_or_else(denied)?;
        if key
            .common
            .public_key_use
            .as_ref()
            .is_some_and(|u| *u != PublicKeyUse::Signature)
            || key
                .common
                .key_operations
                .as_ref()
                .is_some_and(|v| !v.contains(&KeyOperations::Verify))
            || key.common.key_algorithm.is_some_and(|a| a != alg)
        {
            return Err(denied());
        }
        let mut v = Validation::new(head.alg);
        v.set_required_spec_claims(&["exp", "aud", "iss", "sub"]);
        v.set_issuer(&[issuer]);
        v.set_audience(&[resource]);
        v.validate_nbf = true;
        v.leeway = 0;
        let key = DecodingKey::from_jwk(key).map_err(|_| denied())?;
        let claims = decode::<Claims>(token, &key, &v)
            .map_err(|_| denied())?
            .claims;
        let now = jsonwebtoken::get_current_timestamp();
        if claims.sub.trim().is_empty()
            || claims.exp <= now
            || claims.iat > now + 30
            || claims.iat >= claims.exp
        {
            return Err(denied());
        }
        let mut p = Principal::new("oauth", &format!("{issuer}\0{}", claims.sub));
        p.requester = serde_json::json!({"mode":"oauth","issuer":issuer,"subject":claims.sub});
        let words = claims
            .scope
            .split_ascii_whitespace()
            .collect::<BTreeSet<_>>();
        let mut matched = false;
        for g in grants.iter().filter(|g| words.contains(g.scope.as_str())) {
            matched = true;
            p.grant(
                &g.databases,
                &g.scopes,
                &g.preauthorize,
                &g.database_targets,
            );
        }
        if !matched {
            return Err(Error::forbidden());
        }
        Ok(p)
    }
}
