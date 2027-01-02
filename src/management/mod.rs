//! Management API. The checked-in SDL builds the HTTP and WebSocket schema.
//! Typed catalog commands, editor statements and read-only job plans share the
//! data path.
pub(crate) mod catalog;
mod compactions;
mod dual;
mod exports;
pub(crate) mod files;
mod gql;
pub(crate) mod graphs;
pub(crate) mod jobs;
pub(crate) mod metrics;
pub(crate) mod pagination;
mod queries;
mod settings;
pub(crate) mod statements;
use crate::{
    auth::{self, Identity},
    engine::{self, State, Token},
    error::{Error, Result},
    replication::{
        cluster::Replica,
        log::{decode, encode},
        rpc,
    },
    server::App,
    sql::session::Backend,
    value,
};
use axum::{
    Router,
    body::Bytes,
    extract::State as AxumState,
    http::StatusCode,
    middleware,
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value as J, json};
use std::time::Duration;

pub use compactions::Compactions;
pub use exports::Exports;
pub use files::download;
pub use gql::{routes, schema};
pub use jobs::Jobs;
pub use metrics::{Monitor, monitor};

fn str_field<'a>(v: &'a J, key: &str) -> Result<&'a str> {
    v[key]
        .as_str()
        .ok_or_else(|| Error::invalid(format!("expected {key} as a string")))
}
fn uint(v: &J, key: &str) -> Result<u64> {
    str_field(v, key)?
        .parse()
        .map_err(|_| Error::invalid(format!("invalid {key}")))
}
fn int(v: &J, key: &str, fallback: usize) -> Result<usize> {
    if v[key].is_null() {
        return Ok(fallback);
    }
    v[key]
        .as_u64()
        .and_then(|n| n.try_into().ok())
        .ok_or_else(|| Error::invalid(format!("invalid {key}")))
}
fn items<'a>(v: &'a J, key: &str) -> Result<&'a [J]> {
    if v[key].is_null() {
        return Ok(&[]);
    }
    v[key]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| Error::invalid(format!("expected {key} array")))
}
pub fn code(error: &Error) -> &str {
    match error.code.as_str() {
        "40001" => "REVISION_CONFLICT",
        "42501" => "FORBIDDEN",
        "57P03" => "UNAVAILABLE",
        "57014" => "TIMEOUT",
        "53300" => "BUSY",
        "54000" => "LIMIT_EXCEEDED",
        "XX000" => "INTERNAL",
        "42P07" | "42P04" => "ALREADY_EXISTS",
        "42P01" | "3D000" => "NOT_FOUND",
        s => s,
    }
}
fn issue(e: &Error) -> J {
    json!({"code":code(e),"path":[],"message":if e.code=="XX000"{"internal error"}else{e.message.as_str()}})
}
fn receipt(key: &str, outcome: Result<engine::Applied>) -> J {
    match outcome {
        Ok(a) => {
            let mut j = json!({"state":"APPLIED","requestId":key,"resourceId":a.resource,"revision":a.revision.map(|v|v.to_string()),"commitIndex":a.index.to_string(),"issues":[]});
            if let Some(report) = a.graph.and_then(|s| serde_json::from_str::<J>(&s).ok()) {
                graphs::merge(&mut j, report);
            }
            j
        }
        Err(e) => {
            json!({"state":if e.code=="57P03"{"PENDING"}else{"REJECTED"},"requestId":key,"issues":[issue(&e)]})
        }
    }
}
fn database<'a>(state: &'a State, id: &Identity, raw: &str) -> Result<&'a engine::Database> {
    let name = raw
        .strip_prefix("db-")
        .ok_or_else(|| Error::invalid("invalid database ID"))?;
    id.check(name)?;
    state.database(name)
}
async fn change(app: &App, id: &Identity, op: &str, input: &J) -> Result<J> {
    if !id.admin() || op == "applySettings" && !id.cluster_admin() {
        return Err(Error::forbidden());
    }
    let key = str_field(input, "requestId")?;
    let token = Token::new(
        &id.id,
        key,
        &serde_json::to_vec(&(op, input)).map_err(Error::internal)?,
    )?;
    let state = app.node.read().await?;
    if let Some(result) = state.receipt(&token, value::now()) {
        let result = match result {
            Ok(applied) => app.node.wait_delivery(applied).await,
            other => other,
        };
        return Ok(receipt(key, result));
    }
    let base = state.index;
    let task = if op == "applySettings" {
        settings::command(&app.node, &state, &input["draft"])
    } else {
        let user = id.clone();
        let data = input.clone();
        let name = op.to_owned();
        tokio::task::spawn_blocking(move || catalog::command(&state, &user, &name, &data))
            .await
            .map_err(Error::internal)?
    };
    let result = match task {
        Ok(mut cmd) => {
            cmd.token = Some(token);
            app.node.commit(cmd).await
        }
        Err(e) if matches!(e.code.as_str(), "42501" | "XX000") => return Err(e),
        Err(e) => {
            let mut cmd = engine::Command::new("", base, vec![engine::Change::Reject(e)]);
            cmd.token = Some(token);
            app.node.commit(cmd).await
        }
    };
    Ok(receipt(key, result))
}
pub(crate) async fn resolve(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    match op {
        "graphs"
        | "graph"
        | "graphNodes"
        | "graphNeighborhood"
        | "graphLinks"
        | "graphSources"
        | "previewSignalBinding"
        | "signalMemberships"
        | "resolveGraphMeasurements" => {
            let a = if args["input"].is_object() {
                &args["input"]
            } else {
                args
            };
            return graphs::read(app, id, op, a, app.jobs.secret).await;
        }
        "createGraph" | "dropGraph" | "previewGraphEdits" | "applyGraphEdits" => {
            let scoped = graphs::scoped(id, str_field(&args["input"], "databaseId")?)?;
            return graphs::change(
                app,
                &scoped,
                op,
                &args["input"],
                op == "previewGraphEdits",
                None,
            )
            .await;
        }
        "activeActive"
        | "activeActiveChanged"
        | "activeActiveIncidents"
        | "activeActiveBatch"
        | "setActiveActivePaused"
        | "declareWriterLost" => {
            return dual::resolve(&app.node, id, op, args).await;
        }
        "redundancy"
        | "redundancyChanged"
        | "redundancyOperation"
        | "switchActive"
        | "updateRedundancySettings"
        | "promotePassive"
        | "confirmActive" => return app.node.redundancy(op, id, args).await,
        "viewer" => {
            return Ok(json!({"id":id.id,"displayName":id.id,"permissions":id.permissions()}));
        }
        "capabilities" => {
            let s = app.node.store.state.load();
            return Ok(json!({
                "apiVersion":"0.2","serverVersion":env!("CARGO_PKG_VERSION"),"languages":["SQL","INFLUXQL","PROMQL"],
                "subscriptions":true,"maxPageSize":pagination::PAGE_LIMIT,"maxRows":s.setting(0,"MAX_QUERY_ROWS",100_000),
                "maxTimeoutMs":s.setting(0,"QUERY_TIMEOUT_MS",30_000),"maxMetricSamples":metrics::MAX_SAMPLES,"requestRetentionSeconds":engine::REQUEST_RETENTION,
                "passwordAccess":app.node.config.password_access.is_some()
            }));
        }
        "localNode" => return Ok(metrics::local(&app.node, id)),
        "cluster" | "clusterChanged" => return metrics::cluster(&app.node, id).await,
        "metrics" => return metrics::history(&app.node, id, args).await,
        "queryJob" | "queryChanged" | "queryPage" | "cancelQuery" | "activeQueries" => {
            return jobs::route(app, id, op, args).await;
        }
        "sqlStatements" => return queries::route(app, id, op, args).await,
        "exportJob" | "cancelExport" => return exports::route(app, id, op, args).await,
        "previewCompaction" => return compactions::preview(app, id, args).await,
        "automaticMerge" => return compactions::automatic(app, id, args).await,
        "startCompaction" | "compactionJob" | "compactionJobs" | "cancelCompaction" => {
            return compactions::route(app, id, op, args).await;
        }
        "transferLeadership" => {
            use crate::replication::handover;
            let input = &args["input"];
            let request = handover::Request {
                cluster_id: str_field(input, "clusterId")?.into(),
                expected_leader: uint(input, "expectedLeaderId")?,
                target: uint(input, "targetNodeId")?,
            };
            let result = handover::request(&app.node, id, &request).await?;
            return Ok(json!({
                "leaderId":result.leader.to_string(),
                "previousLeaderId":result.previous.to_string(),
                "term":result.term.to_string()
            }));
        }
        "startExport" => {
            app.node.allow_write().map_err(Error::public_write_gate)?;
            return exports::start(app, id, &args["input"]).await;
        }
        "rowHistogram" => return files::histogram(app, id, args).await,
        "segment" => return files::describe(app, id, args).await,
        "startQuery" => return jobs::start(app, id, &args["input"]).await,
        "createDatabase" | "createTable" | "addColumn" | "createMeasurement"
        | "dropMeasurement" | "dropTable" | "dropDatabase" | "applySettings"
        | "executeStatement" => {
            app.node.allow_write().map_err(Error::public_write_gate)?;
            let result = if op == "executeStatement" {
                statements::execute(app, id, &args["input"]).await
            } else {
                change(app, id, op, &args["input"]).await
            };
            // Use only server-generated resource IDs. Raw inputs, request IDs,
            // error messages, settings and query parameters can be sensitive.
            let resource = result.as_ref().ok().and_then(|r| r["resourceId"].as_str());
            let state = match &result {
                Ok(receipt) => receipt["state"].as_str().unwrap_or("UNKNOWN"),
                Err(e) => code(e),
            };
            tracing::info!(actor=%id.id, operation=op, resource, state, "management change");
            return result;
        }
        _ => (),
    }
    let s = app.node.read().await?;
    match op {
        "externalFile" => {
            let raw = str_field(args, "tableId")?;
            let (db, t) = catalog::find_external(&s, id, raw).ok_or_else(|| Error::missing(raw))?;
            let status = db
                .files
                .status(t.location.clone(), t.identity.clone())
                .await;
            Ok(
                json!({"nodeId":app.node.config.node_id.to_string(), "location":t.location, "state":status}),
            )
        }
        "databases" | "tables" | "table" | "segments" | "segmentGroups" | "segmentPeriods"
        | "measurements" | "influxDatabases" => catalog::query(&s, id, op, args),
        "settings" | "validateSettings" if id.cluster_admin() => {
            settings::query(&app.node, &s, op, args)
        }
        // Request IDs are scoped to the caller.
        "operation" if id.can_write() => {
            let req = str_field(args, "requestId")?;
            let actor = if let Some(database) = args["graphDatabaseId"].as_str() {
                graphs::scoped(id, database)?.id
            } else {
                id.id.clone()
            };
            let token = Token::new(&actor, req, &[])?;
            let Some(stored) = s
                .receipts
                .get(&token.key)
                .filter(|r| r.expires > value::now())
            else {
                return Ok(J::Null);
            };
            // Polling a lost response must respect the same durability
            // policy as submitting it. Keep this query nonblocking.
            let single_copy = stored
                .outcome
                .as_ref()
                .is_ok_and(|applied| !app.node.copies_confirmed(applied.index));
            let undelivered = app
                .node
                .config
                .active_active
                .as_ref()
                .is_some_and(|p| p.require_two_copies)
                && s.dual.as_ref().is_some_and(|j| {
                    stored.outcome.as_ref().is_ok_and(|applied| {
                        applied.batch.as_ref().is_some_and(|b| !j.delivered(b))
                    })
                });
            if single_copy || undelivered {
                return Ok(receipt(
                    req,
                    Err(Error::unavailable(
                        "locally committed, waiting for confirmation of the second copy",
                    )),
                ));
            }
            Ok(receipt(req, stored.outcome.clone()))
        }
        _ => Err(Error::forbidden()),
    }
}
pub fn peer_routes(app: App) -> Router {
    let mut routes = Router::new().route("/internal/control", post(internal));
    if app.node.config.pair() || app.node.config.dual() {
        routes = routes.route("/internal/observe", post(observe));
    }
    routes
        .layer(middleware::from_fn_with_state(
            app.node.clone(),
            rpc::authorize,
        ))
        .with_state(app)
}
#[cfg(test)]
#[test]
fn observation_only_allows_status_and_metric_reads() {
    for name in ["localNode", "metrics"] {
        assert!(observation(name));
    }
    for name in [
        "cancelQuery",
        "queryPage",
        "cancelExport",
        "switchActive",
        "applySettings",
        "executeStatement",
        "submit",
        "",
    ] {
        assert!(!observation(name));
    }
}
fn observation(op: &str) -> bool {
    matches!(op, "localNode" | "metrics")
}
async fn observe(AxumState(app): AxumState<App>, body: Bytes) -> Response {
    peer_request(&app, &body, true)
}
async fn internal(AxumState(app): AxumState<App>, body: Bytes) -> Response {
    peer_request(&app, &body, false)
}
fn peer_request(app: &App, body: &[u8], observe_only: bool) -> Response {
    let Ok((id, op, args)) = decode::<(Identity, String, J)>(body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if observe_only && !observation(&op) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let c = &app.node.config;
    // A peer may forward a previously verified principal, never enlarge it.
    if !c.local()
        && !c
            .accounts
            .iter()
            .any(|a| a.id == id.id && a.role == id.role && a.databases == id.databases)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let r = match op.as_str() {
        "localNode" => Ok(metrics::local(&app.node, &id)),
        "metrics" => metrics::local_history(&app.node, &args),
        "queryJob" | "queryChanged" | "queryPage" | "cancelQuery" | "activeQueries" => {
            jobs::local(app, &id, &op, &args)
        }
        "sqlStatements" => queries::local(app, &id, &args),
        "exportJob" | "cancelExport" => exports::local(app, &id, &op, &args),
        "startCompaction" | "compactionJob" | "compactionJobs" | "cancelCompaction" => {
            compactions::local(app, &id, &op, &args)
        }
        _ => Err(Error::forbidden()),
    };
    match encode(&r) {
        Ok(data) => data.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
async fn remote(node: &Replica, target: u64, id: &Identity, op: &str, args: &J) -> Result<J> {
    let res: Result<J> = node
        .net
        .post(
            target,
            &node.peer(target)?,
            if (node.config.pair() || node.config.dual()) && observation(op) {
                "observe"
            } else {
                "control"
            },
            &(id, op, args),
            Duration::from_secs(2),
        )
        .await
        .map_err(|_| {
            Error::unavailable(format!("node {target} unavailable, rerun any lost query"))
        })?;
    res
}
