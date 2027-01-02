use crate::{
    activity::Startup,
    auth,
    config::Config,
    engine::Token,
    error::{Error, Result},
    influx, ingest, postgres,
    replication::{cluster::Replica, rpc},
    sql::session::Backend,
    tls::Channels,
    value,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use axum_server::tls_rustls::RustlsConfig;
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::Semaphore, time::sleep};
use tower::ServiceExt;

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let message = if self.code == "XX000" {
            tracing::error!("Internal server error: {self}");
            "internal server error".to_owned()
        } else {
            self.message
        };
        (status, Json(json!({"error":message,"code":self.code}))).into_response()
    }
}
#[derive(Clone)]
pub struct App {
    pub(crate) mcp_plans: Arc<crate::mcp::changes::Plans>,
    pub backups: Arc<Semaphore>,
    pub jobs: Arc<crate::management::Jobs>,
    pub exports: Arc<crate::management::Exports>,
    pub compactions: Arc<crate::management::Compactions>,
    pub node: Replica,
    pub slots: Arc<Semaphore>,
    pub transfers: Arc<Semaphore>,
    pub ingest_lock: Arc<tokio::sync::Mutex<()>>,
}
impl App {
    pub fn new(node: Replica) -> Self {
        Self {
            mcp_plans: Default::default(),
            backups: Arc::new(Semaphore::new(1)),
            jobs: Default::default(),
            exports: Default::default(),
            compactions: Default::default(),
            node,
            slots: Arc::new(Semaphore::new(16)),
            transfers: Arc::new(Semaphore::new(2)),
            ingest_lock: Default::default(),
        }
    }
}
async fn ping() -> Response {
    (
        StatusCode::NO_CONTENT,
        [
            ("x-influxdb-version", "1.8.10"),
            ("x-monsterdb-version", env!("CARGO_PKG_VERSION")),
        ],
    )
        .into_response()
}
async fn write(
    State(app): State<App>,
    remote: Option<axum::Extension<auth::Identity>>,
    headers: HeaderMap,
    Query(params): Query<BTreeMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    // Set by the listener for remote peers, which must never inherit local admin.
    let id = match remote {
        Some(axum::Extension(id)) => id,
        None => auth::authenticate(&app.node.config, &headers).await?,
    };
    let db = params
        .get("db")
        .ok_or_else(|| Error::invalid("database required"))?
        .clone();
    if !id.can_write() {
        return Err(Error::forbidden());
    }
    app.node.allow_write().map_err(Error::public_write_gate)?;
    if params
        .get("rp")
        .is_some_and(|s| !s.is_empty() && s != "autogen")
    {
        return Err(Error::invalid("unknown retention policy"));
    }
    let unit = params.get("precision").map(String::as_str).unwrap_or("ns");
    let now = value::now();
    let token = if let Some(key) = headers.get("idempotency-key") {
        let mut bytes = rmp_serde::to_vec(&params).map_err(Error::internal)?;
        bytes.extend_from_slice(&body);
        Some(Token::new(
            &id.id,
            key.to_str()
                .map_err(|_| Error::invalid("invalid request ID"))?,
            &bytes,
        )?)
    } else {
        None
    };
    let text = std::str::from_utf8(&body)
        .map_err(|_| Error::new("22021", "Line Protocol input is not UTF-8"))?;
    let mut guard = Some(
        tokio::time::timeout(Duration::from_secs(2), app.ingest_lock.lock())
            .await
            .map_err(|_| Error::new("53300", "ingestion is busy"))?,
    );
    for attempt in 0..3 {
        let current = app.node.read().await?;
        influx::resolve(&current, &id, &db)?;
        if let Some(t) = &token
            && let Some(old) = current.receipt(t, now)
        {
            drop(guard);
            return write_response(app.node.wait_delivery(old?).await?);
        }
        let db = db.clone();
        let data = text.to_owned();
        let unit = unit.to_owned();
        let mut command =
            tokio::task::spawn_blocking(move || ingest::prepare(&current, &db, &data, &unit, now))
                .await
                .map_err(Error::internal)??;
        command.token = token.clone();
        // Shared patches never inherit values during parsing. The local
        // sequencer evaluates them atomically, so a remote ACK must not
        // serialize all collectors behind one network round trip.
        if matches!(
            command.changes.first(),
            Some(crate::engine::Change::Observe(_))
        ) {
            guard.take();
        }
        match app.node.commit(command).await {
            Err(e) if attempt < 2 && token.is_none() && e.code == "40001" => continue,
            result => {
                let applied = result.map_err(Error::public_write_gate)?;
                #[cfg(feature = "test-controls")]
                crate::faults::crash(crate::faults::ACK);
                return write_response(applied);
            }
        }
    }
    Err(Error::conflict())
}
fn write_response(applied: crate::engine::Applied) -> Result<Response> {
    let mut response = StatusCode::NO_CONTENT.into_response();
    if let Some(b) = applied.batch {
        let token = format!("{}:{}:{}", b.writer, b.sequence, b.digest);
        response
            .headers_mut()
            .insert("x-monsterdb-batch", token.parse().map_err(Error::internal)?);
        response
            .headers_mut()
            .insert("x-monsterdb-copies", u16::from(b.copies).into());
    }
    Ok(response)
}
/// Who sent an InfluxQL or PromQL request. The address is unknown with TLS.
pub(crate) struct Caller {
    remote: Option<auth::Identity>,
    headers: HeaderMap,
    address: Option<String>,
}
impl<S: Send + Sync> axum::extract::FromRequestParts<S> for Caller {
    type Rejection = std::convert::Infallible;
    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        Ok(Self {
            remote: parts.extensions.get::<auth::Identity>().cloned(),
            headers: parts.headers.clone(),
            address: parts
                .extensions
                .get::<axum::extract::ConnectInfo<HttpConnection>>()
                .map(|c| c.peer.to_string()),
        })
    }
}
/// What the query log records of a request.
pub(crate) struct Logged {
    pub language: &'static str,
    pub database: String,
    pub text: String,
}
/// `run` returns its result with the number of rows for the query log.
pub(crate) async fn series_query<T: Send + 'static>(
    app: &App,
    caller: Caller,
    logged: Option<Logged>,
    run: impl FnOnce(
        Arc<crate::engine::State>,
        auth::Identity,
        tokio_util::sync::CancellationToken,
    ) -> Result<(T, usize)>
    + Send
    + 'static,
) -> Result<T> {
    let identity = match caller.remote {
        Some(id) => id,
        None => auth::authenticate(&app.node.config, &caller.headers).await?,
    };
    if !identity.can_read() {
        return Err(Error::forbidden());
    }
    let running = logged.map(|l| {
        let agent = caller.headers.get(axum::http::header::USER_AGENT);
        let origin = crate::query_log::Origin {
            user: identity.id.clone(),
            admin: identity.admin(),
            database: l.database.chars().take(128).collect(),
            application: agent
                .and_then(|v| v.to_str().ok())
                .map(|v| v.chars().take(128).collect())
                .unwrap_or_default(),
            client: caller.address,
            language: l.language,
            source: "http",
            in_transaction: false,
        };
        app.node.queries.begin(origin, &l.text, 0)
    });
    let result = evaluate(app, identity, run).await;
    if let Some(running) = running {
        match &result {
            Ok((_, rows)) => running.succeed(*rows),
            Err(e) => running.fail(e),
        }
    }
    result.map(|(data, _)| data)
}
async fn evaluate<T: Send + 'static>(
    app: &App,
    identity: auth::Identity,
    run: impl FnOnce(
        Arc<crate::engine::State>,
        auth::Identity,
        tokio_util::sync::CancellationToken,
    ) -> Result<T>
    + Send
    + 'static,
) -> Result<T> {
    let permit = app
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::new("53300", "query capacity exhausted"))?;
    let current = app.node.read().await?;
    let ms = current.setting(0, "QUERY_TIMEOUT_MS", 30_000);
    let _timer = app.node.monitor.measure();
    let cancel = tokio_util::sync::CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    tokio::time::timeout(
        Duration::from_millis(ms),
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            run(current, identity, cancel)
        }),
    )
    .await
    .map_err(|_| Error::new("57014", "query timeout"))?
    .map_err(Error::internal)?
}
async fn query(
    State(app): State<App>,
    caller: Caller,
    Query(mut params): Query<BTreeMap<String, String>>,
    body: Bytes,
) -> Result<Json<serde_json::Value>> {
    if !body.is_empty() {
        params.extend(
            serde_urlencoded::from_bytes::<BTreeMap<String, String>>(&body)
                .map_err(|_| Error::invalid("invalid query form"))?,
        );
    }
    let sql = params
        .remove("q")
        .ok_or_else(|| Error::invalid("missing query"))?;
    let db = params
        .remove("db")
        .filter(|d| !d.is_empty())
        .unwrap_or_else(|| app.node.config.database.clone());
    let epoch = params
        .get("epoch")
        .filter(|v| !v.is_empty() && *v != "rfc3339")
        .map(|v| ingest::precision(v))
        .transpose()?;
    if params.get("chunked").is_some_and(|s| s == "true") {
        return Err(Error::unsupported("chunked results are not supported"));
    }
    let logged = Logged {
        language: "INFLUXQL",
        // Clients can use another name for a database. Access depends on its own.
        database: match app.node.store.state.load().influx(&db) {
            Ok((found, _)) => found.name.clone(),
            Err(_) => db.clone(),
        },
        text: sql.clone(),
    };
    series_query(&app, caller, Some(logged), move |s, id, cancel| {
        let data = tokio::runtime::Handle::current()
            .block_on(influx::execute(&s, &id, &db, &sql, &cancel))?;
        let rows = data.iter().flatten().map(|s| s.data.rows.len()).sum();
        Ok((Json(influx::response(data, epoch)), rows))
    })
    .await
}
/// Content-free probes for a private load balancer. Do a real ReadIndex
/// round-trip so an isolated former leader cannot pass based on local state.
async fn ready(State(app): State<App>) -> impl IntoResponse {
    health(app.node.read().await.is_ok())
}
async fn leader(State(app): State<App>) -> impl IntoResponse {
    health(app.node.barrier().await.is_ok())
}
fn health(available: bool) -> impl IntoResponse {
    let status = if available {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, [("cache-control", "no-store")])
}
async fn status(State(app): State<App>, headers: HeaderMap) -> Result<impl IntoResponse> {
    auth::authenticate(&app.node.config, &headers).await?;
    let mut status = serde_json::json!(app.node.status());
    if let Some(p) = &app.node.pair {
        status["redundancy"] = app.node.view_pair(p);
    }
    if let Some(d) = &app.node.dual {
        status["activeActive"] = app.node.dual_status(d);
    }
    Ok(Json(status))
}
#[cfg(feature = "test-controls")]
async fn test_control(
    State(app): State<App>,
    axum::extract::Path(action): axum::extract::Path<String>,
) -> Result<impl IntoResponse> {
    use std::sync::atomic::Ordering;
    let n = &app.node;
    if !n.config.test_controls || !n.config.local() {
        return Err(Error::forbidden());
    }
    match action.as_str() {
        "scan-start" | "scan-full" | "scan-samples" => {
            crate::scan_stats::start(action == "scan-full", action == "scan-samples")
        }
        "scan-finish" => return Ok(Json(crate::scan_stats::finish())),
        "footprint" | "usage" => {
            let s = n.store.state.load_full();
            let disk = n.store.disk.clone();
            return Ok(Json(
                tokio::task::spawn_blocking(move || {
                    if action == "usage" {
                        crate::scan_stats::usage(&disk)
                    } else {
                        crate::scan_stats::footprint(&s, &disk)
                    }
                })
                .await
                .map_err(Error::internal)?
                .map_err(Error::internal)?,
            ));
        }
        "pause-flush" => n.store.disk.gate.hold(true),
        "resume-flush" => n.store.disk.gate.hold(false),
        "hold-writes" => {
            n.writes.forget_permits(64);
        }
        "release-writes" => n.writes.add_permits(64),
        "expire-jobs" => app.jobs.clean(value::now() + 601_000_000_000),
        "expire-mcp-plans" => app.mcp_plans.expire_for_test(),
        "isolate" => n.net.isolated.store(true, Ordering::Release),
        "connect" => n.net.isolated.store(false, Ordering::Release),
        "compact" | "checkpoint" => {
            n.checkpoint(action == "compact").await?;
        }
        "fingerprint" => {
            let state = n.store.state.load_full();
            let index = state.index;
            let hash = tokio::task::spawn_blocking(move || state.fingerprint())
                .await
                .map_err(Error::internal)??;
            return Ok(Json(json!({"index":index,"hash":hash})));
        }
        name if crate::faults::arm(name) => (),
        _ => return Err(Error::invalid("unknown test control")),
    }
    Ok(Json(json!(n.status())))
}

fn data_routes(app: App) -> Router {
    Router::new()
        .merge(crate::prometheus::routes())
        .route("/ping", get(ping))
        .route("/write", post(write))
        .route("/query", get(query).post(query))
        .layer(DefaultBodyLimit::max(16 << 20))
        .layer(tower_http::decompression::RequestDecompressionLayer::new().gzip(true))
        .with_state(app)
}
fn admin_routes(app: App) -> anyhow::Result<Router> {
    let r = Router::new()
        .route("/health/ready", get(ready))
        .route("/health/leader", get(leader))
        .route("/cluster/status", get(status))
        .route(
            "/bulk",
            get(crate::bulk::inventory)
                .post(crate::bulk::import)
                .layer(DefaultBodyLimit::max(8 << 20)),
        )
        .merge(crate::ui::routes())
        .merge(crate::transfer::routes())
        .route(
            "/tables/{table}/files/{file}",
            get(crate::management::download),
        )
        .route("/cluster/backup", post(crate::backup::export))
        .route(
            "/cluster/membership",
            post(crate::replication::membership::change),
        )
        .merge(crate::management::routes(&app.node.config.graphql)?);
    #[cfg(feature = "test-controls")]
    let r = r.route("/test/{action}", post(test_control));
    Ok(r.with_state(app))
}

/// The console and its progress page, until the full management API is open.
/// The router stays the same, so no connection is dropped in between.
fn startup_routes(startup: Arc<Startup>, open: Arc<OnceLock<Router>>) -> Router {
    let starting: Router = crate::ui::routes()
        .route(
            "/ui/startup.json",
            get(move |req: axum::extract::Request| async move {
                // Remote peers with a grant have an identity. Others see the login
                // page only. Loopback without TLS is the local administrator.
                let details = req.extensions().get::<auth::Identity>().is_some()
                    || req
                        .extensions()
                        .get::<axum::extract::ConnectInfo<HttpConnection>>()
                        .is_some_and(|c| c.peer.ip().is_loopback());
                ([("cache-control", "no-store")], Json(startup.view(details)))
            }),
        )
        .fallback(|| async {
            (
                [("cache-control", "no-store"), ("retry-after", "1")],
                Error::unavailable("MonsterDB is starting"),
            )
        });
    Router::new().fallback(move |req: axum::extract::Request| {
        let router = open.get().unwrap_or(&starting).clone();
        async move { router.oneshot(req).await }
    })
}

#[derive(Clone, Copy)]
pub(crate) struct HttpConnection {
    pub(crate) peer: std::net::SocketAddr,
    pub(crate) local: Option<std::net::IpAddr>,
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, TcpListener>>
    for HttpConnection
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, TcpListener>) -> Self {
        Self {
            peer: *stream.remote_addr(),
            local: stream.io().local_addr().ok().map(|addr| addr.ip()),
        }
    }
}

/// Grants for peers that are not on loopback.
#[derive(Clone, Default)]
pub struct LanAccess {
    pub read: Option<(crate::config::AnonymousAccess, auth::Identity)>,
    pub write: Option<(crate::config::AnonymousAccess, auth::Identity)>,
    /// Settings with password_access, for account logins without TLS.
    pub password: Option<Arc<Config>>,
}

pub async fn http(
    listener: TcpListener,
    tls: Option<RustlsConfig>,
    router: Router,
    lan: LanAccess,
    management: Option<Arc<Config>>,
) -> std::io::Result<()> {
    let local = tls.is_none();
    let router = router.layer(axum::middleware::from_fn(
        move |mut req: axum::extract::Request, next: axum::middleware::Next| {
            let lan = lan.clone();
            let management = management.clone();
            async move {
                use axum::http::{header, uri::Authority};
                let mut remote = false;
                let mut required_host = None;
                if lan.read.is_some() || lan.write.is_some() || lan.password.is_some() {
                    let Some(connection) = req
                        .extensions()
                        .get::<axum::extract::ConnectInfo<HttpConnection>>()
                    else {
                        return StatusCode::FORBIDDEN.into_response();
                    };
                    let peer = connection.peer;
                    if !peer.ip().is_loopback() {
                        let Some(destination) = connection.local else {
                            return StatusCode::FORBIDDEN.into_response();
                        };
                        let path = req.uri().path();
                        let password = lan.password.filter(|cfg| {
                            cfg.password_access
                                .as_ref()
                                .is_some_and(|p| p.allows_connection(peer.ip(), destination))
                        });
                        let account = match &password {
                            Some(cfg) if req.headers().contains_key(header::AUTHORIZATION) => {
                                match auth::authenticate_account(cfg, req.headers()).await {
                                    Ok(id) => Some(id),
                                    Err(e) => return e.into_response(),
                                }
                            }
                            _ => None,
                        };
                        // Only handlers that use the identity set here may be reachable
                        // from a LAN peer. Others would treat it as the local administrator.
                        let asset = matches!(path, "/" | "/ui") || path.starts_with("/ui/");
                        let console = asset || path == "/graphql";
                        let data = matches!(path, "/write" | "/ping" | "/query")
                            || path.starts_with("/api/v1/");
                        // The login page, liveness and CORS preflights reveal no data.
                        let public = password.is_some()
                            && (asset
                                || path == "/ping"
                                || path == "/graphql"
                                    && req.method() == axum::http::Method::OPTIONS);
                        let allows = |grant: &(crate::config::AnonymousAccess, auth::Identity)| {
                            grant.0.allows_connection(peer.ip(), destination)
                        };
                        let writer = lan.write.filter(allows);
                        let reader = lan.read.filter(allows);
                        let grant = if path == "/write" {
                            writer
                        } else if path == "/ping" {
                            reader.or(writer)
                        } else if console || path == "/query" || path.starts_with("/api/v1/") {
                            reader
                        } else {
                            None
                        };
                        remote = true;
                        // Passwordless access needs the exact address to stop DNS rebinding.
                        if account.is_none() && !public {
                            required_host = Some(destination);
                        }
                        let identity = if let Some(id) = account {
                            if !console && !data && !path.starts_with("/tables/") {
                                return StatusCode::FORBIDDEN.into_response();
                            }
                            Some(id)
                        } else if let Some((_, mut id)) = grant {
                            if console {
                                // Never share query ownership with the loopback administrator.
                                id.id = format!("{}:lan:{}", id.id, peer.ip());
                            }
                            Some(id)
                        } else if public {
                            None
                        } else if password.is_some() && (console || data) {
                            return Error::new("28000", "authentication required").into_response();
                        } else {
                            return StatusCode::FORBIDDEN.into_response();
                        };
                        if let Some(id) = identity {
                            req.extensions_mut().insert(id);
                        }
                    }
                }
                let authority = req.uri().authority().cloned().or_else(|| {
                    req.headers()
                        .get(header::HOST)?
                        .to_str()
                        .ok()?
                        .parse::<Authority>()
                        .ok()
                });
                if let Some(ip) = required_host {
                    if !authority
                        .as_ref()
                        .is_some_and(|a| a.host() == ip.to_string())
                    {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                } else if local
                    && !remote
                    && !authority.as_ref().is_some_and(|a| {
                        matches!(a.host(), "localhost" | "host.docker.internal")
                            || a.host()
                                .trim_matches(['[', ']'])
                                .parse::<std::net::IpAddr>()
                                .is_ok_and(|ip| ip.is_loopback())
                    })
                {
                    return StatusCode::FORBIDDEN.into_response();
                }
                if let Some(origin) = req.headers().get(header::ORIGIN) {
                    let Ok(origin) = origin.to_str() else {
                        return StatusCode::FORBIDDEN.into_response();
                    };
                    if req.headers().get_all(header::ORIGIN).iter().count() != 1
                        || origin.is_empty()
                    {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                    let scheme = if local { "http://" } else { "https://" };
                    let same = authority
                        .as_ref()
                        .is_some_and(|a| origin.strip_prefix(scheme) == Some(a.as_str()));
                    if !same {
                        let Some(cfg) = management.as_ref().filter(|cfg| {
                            req.uri().path() == "/graphql" && cfg.graphql.allows(origin)
                        }) else {
                            return StatusCode::FORBIDDEN.into_response();
                        };
                        // CORS headers alone cannot constrain WebSockets or prevent writes.
                        // Never let an external origin inherit a passwordless local admin.
                        if local {
                            let mut reader =
                                if let Some(id) = req.extensions().get::<auth::Identity>() {
                                    id.clone()
                                } else {
                                    auth::Identity {
                                        id: cfg.database.clone(),
                                        role: crate::config::Access::Reader,
                                        databases: vec![
                                            cfg.anonymous_read_access.as_ref().map_or_else(
                                                || cfg.database.clone(),
                                                |lan| lan.database.clone(),
                                            ),
                                        ],
                                    }
                                };
                            reader.id = format!(
                                "{}:cors:{}",
                                reader.id,
                                auth::token_hash(origin.as_bytes())
                            );
                            req.extensions_mut().insert(reader);
                        }
                    }
                }
                let mut r = next.run(req).await;
                r.headers_mut().insert(
                    header::X_CONTENT_TYPE_OPTIONS,
                    axum::http::HeaderValue::from_static("nosniff"),
                );
                r.headers_mut().insert(
                    header::X_FRAME_OPTIONS,
                    axum::http::HeaderValue::from_static("DENY"),
                );
                r
            }
        },
    ));
    if let Some(tls) = tls {
        axum_server::from_tcp_rustls(listener.into_std()?, tls)?
            .serve(router.into_make_service())
            .await
    } else {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<HttpConnection>(),
        )
        .await
    }
}
async fn tag_indexes(node: Replica) -> std::io::Result<()> {
    loop {
        let tables = node
            .store
            .state
            .load()
            .databases
            .values()
            .flat_map(|db| {
                db.tables
                    .values()
                    .filter(|t| !t.runs.is_empty() && t.directory.get().is_none())
                    .map(|t| (db.name.clone(), t.clone()))
            })
            .collect::<Vec<_>>();
        for (database, table) in tables {
            let store = node.store.clone();
            if let Err(e) = tokio::task::spawn_blocking(move || {
                let built = table.build_tags(|done| {
                    let mut current = store.work.tags.lock();
                    current
                        .get_or_insert_with(|| crate::activity::TagBuild {
                            database: database.clone(),
                            table: table.schema.name.clone(),
                            started: value::now(),
                            segments: table.runs.len(),
                            done,
                        })
                        .done = done;
                });
                store.work.tags.lock().take();
                built
            })
            .await?
            {
                tracing::warn!("tag index unavailable: {e}");
            }
        }
        sleep(Duration::from_secs(5)).await;
    }
}
/// Average background file reads of the integrity sweep, in bytes per second.
const SWEEP_RATE: u64 = 32 << 20;

async fn integrity(node: Replica) -> std::io::Result<()> {
    // A quick start left these checksums open. Do not wait for the daily sweep.
    let (mut files, mut bytes) = (vec![], 0);
    for file in node.store.state.load().files().filter(|f| f.deferred()) {
        bytes += file.meta.size;
        files.push(Arc::downgrade(file));
    }
    if !files.is_empty() {
        let (begun, count) = (Instant::now(), files.len());
        let size = bytes as f64 / (1 << 20) as f64;
        tracing::info!(
            target: "monsterdb::storage",
            "verifying the checksums of {count} Parquet files ({size:.1} MiB) in the background"
        );
        sweep(&node, files, 0., true).await?;
        tracing::info!(
            target: "monsterdb::storage",
            "verified the checksums of {count} Parquet files ({size:.1} MiB) in {:.2} s",
            begun.elapsed().as_secs_f64()
        );
    }
    loop {
        // Avoid pinning a full generation for a day. Only retain a strong
        // reference for the file being read, so compaction can reclaim space.
        let files = node
            .store
            .state
            .load()
            .files()
            .map(Arc::downgrade)
            .collect::<Vec<_>>();
        if files.is_empty() {
            sleep(Duration::from_secs(1)).await;
            continue;
        }
        let spacing = node.config.scrub_seconds as f64 / files.len() as f64;
        sweep(&node, files, spacing, false).await?;
    }
}
/// Checksum files at least `spacing` seconds apart. Optionally skip those that
/// a checkpoint has verified since they were opened.
async fn sweep(
    node: &Replica,
    files: Vec<std::sync::Weak<crate::storage::Block>>,
    spacing: f64,
    deferred: bool,
) -> std::io::Result<()> {
    for file in files {
        // Stagger work over the sweep and cap average background reads.
        // Files retired while we slept can be skipped.
        let Some(size) = file
            .upgrade()
            .filter(|b| !deferred || b.deferred())
            .map(|b| b.meta.size)
        else {
            continue;
        };
        sleep(Duration::from_secs_f64(
            spacing.max(size as f64 / SWEEP_RATE as f64),
        ))
        .await;
        let Some(block) = file.upgrade() else {
            continue;
        };
        let guard = node.store.work.checking_files.start();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            block.scrub()
        })
        .await?
        .map_err(std::io::Error::other)?;
    }
    Ok(())
}
async fn maintenance(app: App) -> std::io::Result<()> {
    let node = &app.node;
    let mut last = Instant::now();
    loop {
        sleep(Duration::from_millis(250)).await;
        if let Some(hash) = node.store.disk.fault.get() {
            return Err(std::io::Error::other(format!(
                "damaged storage segment {hash}"
            )));
        }
        app.jobs.clean(value::now());
        app.mcp_plans.clean();
        {
            let mut slot = node.verification.lock();
            if slot
                .as_ref()
                .is_some_and(|p| p.touched.elapsed() > Duration::from_secs(60))
            {
                *slot = None
            }
        }
        if let Err(e) = node.metrics().running_state {
            return Err(std::io::Error::other(e.to_string()));
        }
        let (bytes, threshold) = {
            let s = node.store.state.load();
            (
                s.pending_bytes,
                s.setting(node.config.node_id, "FLUSH_BATCH_BYTES", 16 << 20),
            )
        };
        if bytes > 0
            && (bytes >= threshold
                || last.elapsed() >= Duration::from_secs(node.config.checkpoint_seconds))
        {
            node.raft
                .trigger()
                .snapshot()
                .await
                .map_err(std::io::Error::other)?;
            last = Instant::now();
        }
    }
}
async fn stop_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            signal=tokio::signal::ctrl_c()=>signal,
            _=term.recv()=>Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}
pub async fn serve(config: Config, bootstrap: bool) -> anyhow::Result<bool> {
    let begun = Instant::now();
    let c = Arc::new(config);
    let channels = Channels::new(&c)?;
    let bind = c.listeners();
    let mcp = crate::mcp::Listener::bind(&c).await?;
    let (api, pg, raft, admin) = tokio::try_join!(
        TcpListener::bind(bind.http),
        TcpListener::bind(bind.postgres),
        TcpListener::bind(bind.raft),
        TcpListener::bind(bind.admin)
    )?;
    let mut lan = LanAccess::default();
    if let Some(grant) = &c.anonymous_read_access {
        lan.read = Some((grant.clone(), auth::Identity::anonymous_read_access(&c)?));
    }
    if let Some(grant) = &c.password_access {
        tracing::warn!(
            "account logins without TLS are enabled for {:?}. Passwords and data travel unencrypted, so use this only on a trusted network",
            grant.allowed_cidrs
        );
        lan.password = Some(c.clone());
    }
    // Loading the data can take minutes. Serve the console meanwhile. The admin
    // listener never accepts anonymous writes.
    let mut services = tokio::task::JoinSet::new();
    let startup = Arc::new(Startup::default());
    let management = Arc::new(OnceLock::new());
    services.spawn(http(
        admin,
        channels.public.clone(),
        startup_routes(startup.clone(), management.clone()),
        lan.clone(),
        Some(c.clone()),
    ));
    tracing::info!(
        "dashboard available on {}, showing the progress of this start",
        bind.admin
    );
    let node = Replica::new(c.clone(), channels.client, bootstrap, &startup).await?;
    let app = App::new(node.clone());
    tracing::info!(
        "MonsterDB {} node {} listening on HTTP {}, PostgreSQL {}, Raft {}, management {}",
        env!("CARGO_PKG_VERSION"),
        c.node_id,
        bind.http,
        bind.postgres,
        bind.raft,
        bind.admin
    );
    tracing::info!("startup took {:.2} s", begun.elapsed().as_secs_f64());
    if !node.raft.is_initialized().await? {
        if c.single() || c.dual() {
            tracing::warn!(
                "data directory {} is not initialized. If this is a new database, stop the server and start it once with --bootstrap",
                c.data_dir.display()
            );
        } else {
            tracing::warn!(
                "this node has not joined a cluster yet. For a new cluster, start only node 1 once with --bootstrap"
            );
        }
    }
    let _ = management.set(admin_routes(app.clone())?);
    if let Some(listener) = mcp {
        services.spawn(listener.serve(app.clone()));
    }
    services.spawn(crate::tls::peers(
        raft,
        channels.peer,
        rpc::router(node.clone()).merge(crate::management::peer_routes(app.clone())),
    ));
    if let Some(grant) = &c.anonymous_write_access {
        lan.write = Some((grant.clone(), auth::Identity::anonymous_write_access(&c)?));
    }
    services.spawn(http(
        api,
        channels.public,
        data_routes(app.clone()),
        lan,
        None,
    ));
    services.spawn(postgres::listen(
        pg,
        node.clone(),
        channels.pg,
        app.slots.clone(),
    ));
    if node.pair.is_some() {
        services.spawn(crate::replication::pair::monitor(node.clone()));
    }
    if node.dual.is_some() {
        services.spawn(crate::replication::dual::monitor(node.clone()));
    }
    services.spawn(maintenance(app));
    services.spawn(integrity(node.clone()));
    services.spawn(tag_indexes(node.clone()));
    services.spawn(crate::slices::keep_limit(node.clone()));
    services.spawn(crate::slices::merge(node.clone()));
    services.spawn(crate::compact::reclaim(node.clone()));
    services.spawn(crate::management::monitor(node.clone()));
    let result = tokio::select! {
        result=services.join_next()=>result.expect("server task")?,
        result=stop_signal()=>result,
    };
    node.store.slices.close();
    services.shutdown().await;
    node.raft.shutdown().await?;
    result?;
    Ok(node.pair.as_ref().is_some_and(|p| p.restarting()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, extract::Request};

    #[tokio::test]
    async fn console_opens_before_the_database() {
        let open = Arc::new(OnceLock::new());
        let router = startup_routes(Default::default(), open.clone());
        let get = async |path: &str, access: bool| {
            let mut req = Request::get(path).body(Body::empty()).unwrap();
            if access {
                req.extensions_mut().insert(auth::Identity {
                    id: "reader".into(),
                    role: crate::config::Access::Reader,
                    databases: vec![],
                });
            }
            let r = router.clone().oneshot(req).await.unwrap();
            let status = r.status();
            let body = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
            (status, String::from_utf8_lossy(&body).into_owned())
        };
        assert_eq!(get("/ui/", false).await.0, StatusCode::OK);
        let (status, body) = get("/graphql", true).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("57P03"), "{body}");
        assert_eq!(
            get("/health/ready", false).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(
            !get("/ui/startup.json", false)
                .await
                .1
                .contains("totalFiles")
        );
        assert!(get("/ui/startup.json", true).await.1.contains("totalFiles"));

        let full = Router::new().route("/graphql", axum::routing::get(|| async { "open" }));
        open.set(full).unwrap();
        assert_eq!(get("/graphql", false).await.1, "open");
        assert_eq!(get("/ui/startup.json", true).await.0, StatusCode::NOT_FOUND);
    }
}
