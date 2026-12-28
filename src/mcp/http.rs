//! Authentication and network boundaries are applied before MCP negotiation.
use super::{
    Server,
    auth::Auth,
    config::{HostPolicy, Mcp, McpAuth},
    tools,
};
use crate::{
    config::Config,
    server::{App, HttpConnection},
};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header, uri::Authority},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use axum_server::tls_rustls::RustlsConfig;
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::net::TcpListener;

const BODY_LIMIT: usize = 1024 * 1024;
const METADATA: &str = "/.well-known/oauth-protected-resource/mcp";
pub(crate) struct Listener {
    socket: TcpListener,
    tls: Option<RustlsConfig>,
    guard: Arc<Guard>,
}
struct Guard {
    cfg: Mcp,
    hosts: HostPolicy,
    auth: Auth,
}
impl Listener {
    pub async fn bind(c: &Config) -> anyhow::Result<Option<Self>> {
        let Some(cfg) = c.mcp.as_ref().filter(|m| m.enabled) else {
            return Ok(None);
        };
        let tls = cfg.server_tls()?;
        let guard = Arc::new(Guard {
            cfg: cfg.clone(),
            hosts: cfg.host_policy(),
            auth: Auth::new(cfg.auth.clone())?,
        });
        Ok(Some(Self {
            socket: TcpListener::bind(cfg.listen).await?,
            tls,
            guard,
        }))
    }
    pub async fn serve(self, app: App) -> std::io::Result<()> {
        let cfg = &self.guard.cfg;
        let server = Server::new(app);
        // The outer middleware checks the exact host AND port, including HTTP/2
        // authority, and rejects forwarded headers and ambiguous credentials.
        let config = StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true)
            .with_max_request_body_bytes(BODY_LIMIT)
            .disable_allowed_hosts()
            .with_allowed_origins(cfg.allowed_origins.clone());
        let service: StreamableHttpService<Server, LocalSessionManager> =
            StreamableHttpService::new(move || Ok(server.clone()), Default::default(), config);
        let mut router = Router::new().route_service("/mcp", service);
        if let McpAuth::Oauth {
            issuer,
            resource,
            grants,
            ..
        } = &cfg.auth
        {
            let metadata = json!({"resource":resource,"authorization_servers":[issuer],"bearer_methods_supported":["header"],
                "scopes_supported":grants.iter().map(|g|&g.scope).collect::<Vec<_>>()});
            router = router.route(METADATA, get(move || async move { Json(metadata) }));
        }
        if cfg.allow_insecure_http {
            tracing::warn!(address=%cfg.listen, allowed_cidrs=?cfg.allowed_cidrs, "MCP LAN HTTP enabled. Bearer tokens and data travel unencrypted");
        }
        tracing::info!(address=%cfg.listen,tls=self.tls.is_some(),"MCP enabled at /mcp");
        let router = router.layer(middleware::from_fn_with_state(self.guard, guard));
        if let Some(tls) = self.tls {
            axum_server::from_tcp_rustls(self.socket.into_std()?, tls)?
                .serve(router.into_make_service())
                .await
        } else {
            axum::serve(
                self.socket,
                router.into_make_service_with_connect_info::<HttpConnection>(),
            )
            .await
        }
    }
}
impl Guard {
    fn challenge(&self, forbidden: bool, missing: bool, required: Option<&str>) -> Response {
        let status = if forbidden {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::UNAUTHORIZED
        };
        let mut v = String::from("Bearer realm=\"MonsterDB MCP\"");
        if let McpAuth::Oauth { resource, .. } = &self.auth.policy {
            let base = resource.strip_suffix("/mcp").unwrap_or(resource);
            v.push_str(&format!(", resource_metadata=\"{base}{METADATA}\""));
            if let Some(scope) = required {
                v.push_str(&format!(", scope=\"{scope}\""));
            }
        }
        if forbidden {
            v.push_str(", error=\"insufficient_scope\"")
        } else if !missing {
            v.push_str(", error=\"invalid_token\"")
        }
        (status, [(header::WWW_AUTHENTICATE, v)]).into_response()
    }

    fn accepts(&self, req: &Request) -> bool {
        let connection = req
            .extensions()
            .get::<axum::extract::ConnectInfo<HttpConnection>>();
        if self.cfg.allow_insecure_http {
            let Some(axum::extract::ConnectInfo(connection)) = connection else {
                return false;
            };
            if !connection.local.is_some_and(|local| {
                crate::config::lan_connection(&self.cfg.allowed_cidrs, connection.peer.ip(), local)
            }) {
                return false;
            }
        }
        if req.uri().query().is_some()
            || req
                .headers()
                .keys()
                .any(|k| k == "forwarded" || k.as_str().starts_with("x-forwarded-"))
        {
            return false;
        }
        let mut hosts = req.headers().get_all(header::HOST).iter();
        let host = hosts.next();
        if hosts.next().is_some() {
            return false;
        }
        let parsed = host.and_then(|h| h.to_str().ok()?.parse::<Authority>().ok());
        if host.is_some() && parsed.is_none() {
            return false;
        }
        let direct = req.uri().authority();
        if let (Some(a), Some(b)) = (&parsed, direct)
            && a != b
        {
            return false;
        }
        let Some(a) = direct.or(parsed.as_ref()) else {
            return false;
        };
        let port = a
            .port_u16()
            .unwrap_or(if self.cfg.tls.is_some() { 443 } else { 80 });
        !a.as_str().contains('@')
            && port == self.cfg.listen.port()
            && self
                .hosts
                .allows(a.host(), connection.and_then(|c| c.0.local))
    }
}
async fn guard(State(g): State<Arc<Guard>>, req: Request, next: Next) -> Response {
    if !g.accepts(&req) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut origins = req.headers().get_all(header::ORIGIN).iter();
    let origin = origins.next().cloned();
    if origins.next().is_some()
        || origin
            .as_ref()
            .is_some_and(|o| !g.cfg.allowed_origins.iter().any(|x| o == x))
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = if req.method() == Method::OPTIONS && origin.is_some() {
        let mut response = StatusCode::NO_CONTENT.into_response();
        let h = response.headers_mut();
        h.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        h.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static(
                "authorization, content-type, accept, mcp-protocol-version, mcp-method, mcp-name",
            ),
        );
        response
    } else if req.uri().path() == "/mcp" {
        authenticated(&g, req, next).await
    } else {
        next.run(req).await
    };
    let h = response.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if let Some(origin) = origin {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        h.append(header::VARY, HeaderValue::from_static("Origin"));
        h.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static("www-authenticate, mcp-protocol-version"),
        );
    }
    response
}

async fn authenticated(g: &Guard, mut req: Request, next: Next) -> Response {
    let p = match g.auth.login(req.headers()).await {
        Ok(p) => p,
        Err(e) => {
            return g.challenge(
                e.code == "42501",
                !req.headers().contains_key(header::AUTHORIZATION),
                None,
            );
        }
    };
    req.headers_mut().remove(header::AUTHORIZATION);
    // OAuth clients need an HTTP challenge to request additional scopes.
    // Dispatch repeats the permission check for every transport.
    if let McpAuth::Oauth { grants, .. } = &g.auth.policy
        && req.method() == Method::POST
    {
        let Ok(body) = to_bytes(std::mem::take(req.body_mut()), BODY_LIMIT).await else {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        };
        if let Ok(msg) = serde_json::from_slice::<Value>(&body)
            && msg["method"] == "tools/call"
            && let Some(tool) = msg["params"]["name"].as_str()
            && tools::definitions().iter().any(|t| t.name == tool)
        {
            let args = &msg["params"]["arguments"];
            let change = (tool == "prepare_change")
                .then(|| super::changes::required(args))
                .flatten();
            let allowed = |principal: &super::Principal| {
                tools::authorized(principal, tool, args)
                    && change.as_ref().is_none_or(|(scope, target)| {
                        args["database"]
                            .as_str()
                            .is_none_or(|db| principal.writer(db, *scope, target).is_ok())
                    })
            };
            if !allowed(&p) {
                // Ask for one matching issuer grant, never every configured scope.
                // When no configured scope would work, do not suggest escalation.
                let grant = grants
                    .iter()
                    .filter(|grant| {
                        let mut candidate = super::Principal::default();
                        candidate.grant(&grant.databases, &grant.scopes, &grant.database_targets);
                        allowed(&candidate)
                    })
                    .min_by_key(|g| (g.scopes.len(), g.databases.len(), g.database_targets.len()));
                return g.challenge(true, false, grant.map(|v| v.scope.as_str()));
            }
        }
        *req.body_mut() = Body::from(body);
    }
    req.extensions_mut().insert(p);
    next.run(req).await
}
