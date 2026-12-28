//! Short-lived, principal-bound plans. Approval has its own management-port
//! credential and is deliberately absent from the model's tool inventory.
use super::{
    App, Error, Instant, J, Principal, Result, Scope, Server, auth, config::Automatic, encoded_len,
    json, management, value,
};
use crate::{
    auth::{Identity, token_hash},
    config::Access,
    engine::{Command, Token},
    management::statements,
    sql::{
        params,
        session::Backend,
        syntax::{self, Sql},
    },
};
use axum::{
    Json,
    extract::{Path, State as Service},
    http::{HeaderMap, header},
};
use parking_lot::Mutex;
use serde::Deserialize;
use sqlparser::ast::{FromTable, ObjectType, SetExpr, Statement};
use std::{collections::BTreeMap, time::Duration};

const LIFE: Duration = Duration::from_secs(300);
const BUDGET: usize = 64 << 20;

struct Intent {
    target: String,
    scope: Scope,
    auto: Option<Automatic>,
    warnings: Vec<&'static str>,
}
impl Intent {
    fn parse(sql: &Sql) -> Result<Self> {
        let mut warnings = Vec::new();
        let mut auto = None;
        let (target, scope) = match sql {
            Sql::Series(t, _) => (syntax::name(&t.name)?, Scope::Ddl),
            Sql::AddTag(t, _) => (t.clone(), Scope::Ddl),
            Sql::CreateView(v) => (v.name.clone(), Scope::Ddl),
            Sql::DropView(n) | Sql::DropInflux(n) | Sql::DropSqlView { name: n, .. } => {
                (n.clone(), Scope::Drop)
            }
            Sql::CreateSqlView(v) => {
                if v.replace {
                    warnings.push("Replaces the view definition for all readers.")
                } else {
                    auto = Some(Automatic::CreateView);
                }
                (v.name.clone(), Scope::Ddl)
            }
            Sql::CreateInflux(n, _) => (n.clone(), Scope::Ddl),
            Sql::Standard(stmt) => match stmt.as_ref() {
                Statement::Insert(i) => {
                    let name = params::target(&i.table)?;
                    if i.source
                        .as_ref()
                        .is_some_and(|q| matches!(q.body.as_ref(), SetExpr::Values(_)))
                    {
                        auto = Some(Automatic::Insert);
                    }
                    (name, Scope::Write)
                }
                Statement::Update(u) => {
                    if u.selection.is_none() {
                        warnings.push("No WHERE clause. Updates all rows.")
                    }
                    (params::table(&u.table.relation)?, Scope::Write)
                }
                Statement::Delete(d) => {
                    let (FromTable::WithFromKeyword(v) | FromTable::WithoutKeyword(v)) = &d.from;
                    if d.selection.is_none() {
                        warnings.push("No WHERE clause. Deletes all rows.")
                    }
                    let table = v
                        .first()
                        .ok_or_else(|| Error::invalid("missing DELETE target"))?;
                    (params::table(&table.relation)?, Scope::Write)
                }
                Statement::CreateDatabase { db_name, .. } => {
                    (syntax::name(db_name)?, Scope::CreateDatabase)
                }
                Statement::CreateTable(t) => (syntax::name(&t.name)?, Scope::Ddl),
                Statement::AlterTable(t) => (syntax::name(&t.name)?, Scope::Ddl),
                Statement::Drop {
                    object_type, names, ..
                } if names.len() == 1 => {
                    let scope = match object_type {
                        ObjectType::Database => Scope::DropDatabase,
                        ObjectType::Table => Scope::Drop,
                        _ => return Err(Error::unsupported("unsupported DROP target")),
                    };
                    (syntax::name(&names[0])?, scope)
                }
                _ => return Err(Error::unsupported("expected one data or catalog change")),
            },
        };
        if matches!(scope, Scope::Drop | Scope::DropDatabase) {
            warnings
                .push("Removes an object. Dropping a table or native database deletes its data.");
        }
        Ok(Self {
            target,
            scope,
            auto,
            warnings,
        })
    }
    // Only consult the catalog after authorizing the statement and target.
    fn bind(&mut self, sql: &Sql, db: &crate::engine::Database) -> Result<()> {
        match sql {
            Sql::CreateInflux(n, target) => {
                if *n == db.name {
                    self.warnings
                        .push("Redirects existing Influx clients for this database.");
                }
                if let syntax::Influx::Table(t, _) = target
                    && !db.tables.contains_key(t)
                {
                    self.warnings
                        .push("Also creates the shared time-series table.");
                }
            }
            Sql::Standard(s)
                if matches!(s.as_ref(), Statement::Insert(_))
                    && db.table(&self.target)?.schema.series =>
            {
                self.auto = None;
                self.warnings
                    .push("Matching timestamps and tags can overwrite supplied fields.");
            }
            _ => {}
        }
        Ok(())
    }
}

/// Parse the target without consulting a database for OAuth step-up. A malformed
/// statement is handled by the tool, with its normal syntax and help response.
pub(super) fn required(a: &J) -> Option<(Scope, String)> {
    let text = a["statement"].as_str().filter(|s| s.len() <= 256 << 10)?;
    let intent = Intent::parse(&syntax::one(text).ok()?).ok()?;
    Some((intent.scope, intent.target))
}

fn writer(app: &App, scope: Scope) -> Result<(u64, Option<u64>)> {
    let n = &app.node;
    n.allow_write().map_err(Error::public_write_gate)?;
    if let Some(pair) = &n.pair
        && n.view_pair(pair)["writable"] != true
    {
        return Err(Error::unavailable(
            "pair does not currently meet its write policy",
        ));
    }
    if let Some(d) = &n.dual {
        let v = n.dual_status(d);
        if scope != Scope::Write
            && (v["catalogOwnerId"].as_str().and_then(|id| id.parse().ok())
                != Some(n.config.node_id)
                || v["connected"] != true)
        {
            return Err(Error::new(
                "READ_ONLY",
                format!("use connected catalog owner {}", v["catalogOwnerId"]),
            ));
        }
        if v["acceptingWrites"] != true {
            return Err(Error::unavailable("writer is not accepting changes"));
        }
    }
    let status = n.status();
    if !status.ready {
        return Err(Error::unavailable("writer not ready"));
    }
    if status.leader_id != Some(status.node_id) {
        return Err(Error::new(
            "WRONG_NODE",
            "prepare on the writer from get_status.writerNodeId",
        ));
    }
    Ok((status.term, n.pair.as_ref().map(|p| p.epoch())))
}

#[derive(Clone, PartialEq, Eq)]
enum Decision {
    Waiting,
    Approved,
    Denied,
    Submitted,
}
struct Plan {
    key: String,
    owner: String,
    requester: J,
    db: String,
    input: J,
    preview: J,
    fingerprint: String,
    scope: Scope,
    target: String,
    command: Option<Command>,
    tag: String,
    revision: u64,
    read_index: u64,
    writer: (u64, Option<u64>),
    decided: Decision,
    automatic: Option<Automatic>,
    result: Option<J>,
    created: Instant,
    size: usize,
}
impl Plan {
    fn summary(&self) -> J {
        let mut out = self.preview.clone();
        out["approval"] = json!(match self.decided {
            Decision::Approved => "APPROVED",
            Decision::Waiting => "WAITING",
            Decision::Denied => "DENIED",
            Decision::Submitted => "CONSUMED",
        });
        if encoded_len(&out) > super::MAX_RESULT - 2048 {
            out["statement"] = J::Null;
            out["effects"] = J::Null;
            out["parameters"] = J::Null;
            out["previewPages"] = json!(self.preview.to_string().len().div_ceil(PREVIEW_CHUNK));
            out["fullPreview"] = json!(
                "Use get_operation with planId and previewPage starting at 1. Concatenate the base64 data, decode once and read the complete JSON preview."
            );
        }
        out
    }

    fn page(&self, page: usize) -> Result<J> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        let content = serde_json::to_vec(&self.preview).map_err(Error::internal)?;
        let mut pieces = content.chunks(PREVIEW_CHUNK);
        let count = pieces.len();
        let data = pieces
            .nth(page.saturating_sub(1))
            .filter(|_| page > 0)
            .ok_or_else(|| Error::invalid("preview page out of range"))?;
        Ok(
            json!({"planId":self.preview["planId"],"requestId":self.input["requestId"],
            "state":"PREVIEW","digest":self.preview["digest"],"previewPage":page,
            "previewPages":count,"encoding":"base64","data":STANDARD.encode(data)}),
        )
    }
}
// A multiple of three means slices can be decoded separately or concatenated.
const PREVIEW_CHUNK: usize = 96 * 1024;
#[derive(Default)]
pub(crate) struct Plans(Mutex<BTreeMap<String, Plan>>);
impl Plans {
    #[cfg(feature = "test-controls")]
    pub fn expire_for_test(&self) {
        for p in self.0.lock().values_mut() {
            p.created -= LIFE;
        }
        self.clean();
    }
    pub fn clean(&self) {
        self.0.lock().retain(|_, p| p.created.elapsed() < LIFE)
    }
}
fn expired() -> Error {
    Error::new(
        "PLAN_EXPIRED",
        "plan unavailable, check get_operation before preparing again",
    )
}
fn reviewer(app: &App, h: &HeaderMap) -> Result<()> {
    let digest = app
        .node
        .config
        .mcp
        .as_ref()
        .filter(|c| c.enabled)
        .and_then(|c| c.approval_token_hash.as_deref())
        .ok_or_else(Error::forbidden)?;
    if h.contains_key(header::ORIGIN)
        || !auth::bearer(h).is_some_and(|s| auth::matches_digest(s, digest))
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
pub(crate) async fn review(
    Service(app): Service<App>,
    Path(id): Path<String>,
    h: HeaderMap,
) -> Result<impl axum::response::IntoResponse> {
    reviewer(&app, &h)?;
    app.mcp_plans.clean();
    let plans = app.mcp_plans.0.lock();
    let p = plans.get(&id).ok_or_else(expired)?;
    let mut out = p.preview.clone();
    out["requester"] = p.requester.clone();
    out["parameters"] = p.input["parameters"].clone();
    out["approval"] = p.summary()["approval"].clone();
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(out)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Review {
    digest: String,
    approve: bool,
}
pub(crate) async fn decide(
    Service(app): Service<App>,
    Path(id): Path<String>,
    h: HeaderMap,
    Json(choice): Json<Review>,
) -> Result<Json<J>> {
    reviewer(&app, &h)?;
    app.mcp_plans.clean();
    let mut plans = app.mcp_plans.0.lock();
    let p = plans.get_mut(&id).ok_or_else(expired)?;
    if p.decided != Decision::Waiting || p.preview["digest"] != choice.digest {
        return Err(Error::conflict());
    }
    p.decided = if choice.approve {
        Decision::Approved
    } else {
        Decision::Denied
    };
    tracing::info!(plan=%id,approve=choice.approve,"MCP reviewer decision");
    Ok(Json(json!({"planId":id,"approved":choice.approve})))
}

fn actor(p: &Principal, db: &str, node: u64) -> String {
    // Separate durable retry spaces by credential, database and originating node.
    format!("{}:{node}:{}", p.id, token_hash(db.as_bytes()))
}
fn millis(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.
}
fn affected(tag: &str) -> Option<&str> {
    if matches!(tag.split(' ').next(), Some("INSERT" | "UPDATE" | "DELETE")) {
        tag.split(' ').next_back()
    } else {
        None
    }
}

/// Report only evidence for this exact request, never just a healthy peer.
/// A durable local receipt can exist even if the second copy timed out.
fn delivery(app: &App, key: &str, result: &mut J) {
    let node = &app.node;
    let state = node.store.state.load();
    let applied = state
        .receipts
        .get(key)
        .filter(|r| r.expires > value::now())
        .and_then(|r| r.outcome.as_ref().ok());
    if let Some(a) = applied {
        result["commitIndex"] = json!(a.index.to_string());
    }
    let status = match result["state"].as_str() {
        Some("REJECTED") => "REJECTED",
        Some("UNKNOWN") => "UNKNOWN",
        Some("PENDING") if applied.is_some() => "SECOND_COPY_PENDING",
        Some("PENDING") => "UNCONFIRMED",
        _ if result["commitIndex"].is_null() => "NO_CHANGE",
        _ if node.config.single() => "LOCAL_COMMIT",
        _ if let Some(d) = &state.dual => match applied.and_then(|a| a.batch.as_ref()) {
            Some(b) if d.delivered(b) => "TWO_COPIES",
            Some(_) => "SECOND_COPY_PENDING",
            None => "LOCAL_COMMIT",
        },
        _ if let Some(pair) = &node.pair => {
            let view = node.view_pair(pair);
            let confirmed = view["peerDurableIndex"]
                .as_str()
                .and_then(|v| v.parse::<u64>().ok());
            if applied.is_some_and(|a| {
                (view["state"] == "IN_SYNC" && confirmed.is_some_and(|v| v >= a.index))
                    || (view["requireTwoCopies"] == true && node.copies_confirmed(a.index))
            }) {
                "TWO_COPIES"
            } else {
                "LOCAL_COMMIT"
            }
        }
        _ => "MAJORITY_COMMIT",
    };
    result["delivery"] = json!(status);
}

fn effects(cmd: Option<&Command>) -> Vec<J> {
    use crate::engine::Change;
    let Some(cmd) = cmd else { return Vec::new() };
    cmd.changes.iter()
        .map(|c| match c {
            Change::Schema { schema, .. } => json!({
                "table":schema.name,
                "columns":schema.columns.iter().map(|c|&c.name).collect::<Vec<_>>()
            }),
            Change::CreateSqlView { view, .. } => json!({
                "view":view.name,
                "dependencies":view.relations.iter().map(|v|&v.name).collect::<Vec<_>>()
            }),
            Change::CreateInflux(n) => json!({"influxDatabase":n.name,"target":n.target}),
            Change::CreateView(v) => json!({"measurement":v.name,"source":v.table,"lookup":v.join.as_ref().map(|j|&j.table)}),
            Change::Write { table, rows, .. } => json!({"table":table,"changedKeys":rows.len()}),
            Change::Observe(o) => json!({"table":o.table,"points":o.size().0}),
            Change::DropInflux { name, .. } => json!({"removeInfluxName":name,"preservesSource":true}),
            Change::DropTable { name, .. } => json!({"removeTable":name,"deletesData":true}),
            Change::DropSqlView { name, .. } => json!({"removeView":name,"preservesSource":true}),
            Change::DropView { name, .. } => json!({"removeMeasurement":name,"preservesSource":true}),
            Change::DropDatabase => json!({"removeDatabase":cmd.db,"deletesData":true}),
            Change::CreateDatabase => json!({"createDatabase":cmd.db}),
            _ => json!({"target":"see target and commandTag"}),
        })
        .collect()
}
fn parameter_summary(values: &J) -> Vec<J> {
    values
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| {
            json!({
                "name":v["name"],"dataType":v["dataType"],"sqlNull":v["value"].is_null(),
                "encodedBytes":encoded_len(&v["value"])
            })
        })
        .collect()
}

impl Server {
    pub async fn prepare(&self, p: &Principal, a: J) -> Result<J> {
        let _permits = self.acquire(p)?;
        let _slot = self
            .app
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::new("53300", "no query slots available"))?;
        let started = Instant::now();
        let db = a["database"].as_str().unwrap();
        let text = a["statement"].as_str().unwrap();
        if text.len() > 256 << 10 {
            return Err(Error::limit("statement over 256 KiB"));
        }
        p.reader(db, Scope::Read)?;
        let sql = syntax::one(text)?;
        statements::check(&sql)?;
        let mut intent = Intent::parse(&sql)?;
        let mut id = p.writer(db, intent.scope, &intent.target)?;
        if intent.scope == Scope::DropDatabase && intent.target == self.app.node.config.database {
            return Err(Error::new(
                "55006",
                "the default database cannot be dropped",
            ));
        }
        let role = writer(&self.app, intent.scope)?;
        let state = self.app.node.read().await?;
        let database = state.database(db)?;
        intent.bind(&sql, database)?;
        let node = self.app.node.config.node_id;
        id.id = actor(p, db, node);
        let max = state.setting(0, "QUERY_TIMEOUT_MS", 30_000).min(50000);
        let timeout = a["timeoutMs"].as_u64().unwrap_or(max.min(10000));
        if timeout > max {
            return Err(Error::limit("timeout exceeds node limit"));
        }
        let input = json!({"databaseId":database.id(),"statement":text,"requestId":a["requestId"],
            "parameters":a["parameters"],"timeoutMs":timeout});
        let token = statements::statement_token(&id, &input)?;
        if let Some(old) = state
            .receipts
            .get(&token.key)
            .filter(|r| r.expires > value::now())
        {
            if old.fingerprint != token.fingerprint {
                return Err(Error::new(
                    "23505",
                    "request ID reused with different content",
                ));
            }
            let mut r = self.operation(p, &a).await?;
            r["replayed"] = json!(true);
            return Ok(r);
        }
        let plans = &self.app.mcp_plans;
        plans.clean();
        if let Some(old) = plans.0.lock().values().find(|q| q.key == token.key) {
            return if old.fingerprint != token.fingerprint {
                Err(Error::new(
                    "23505",
                    "request ID already bound to another plan",
                ))
            } else {
                Ok(old.summary())
            };
        }
        let (tag, command) = tokio::time::timeout(
            Duration::from_millis(timeout),
            statements::prepare(state.clone(), &id, &input, &sql),
        )
        .await
        .map_err(|_| Error::new("57014", "planning timed out, no change submitted"))??;
        let size = command
            .as_ref()
            .map(Command::check_size)
            .transpose()?
            .unwrap_or(0);
        let plan_id = format!("plan-{node}-{}", uuid::Uuid::new_v4().simple());
        let hash = token_hash(
            &serde_json::to_vec(&(
                &plan_id,
                &id.id,
                &input,
                database.revision,
                role,
                state.index,
            ))
            .map_err(Error::internal)?,
        );
        let approval = !intent.auto.is_some_and(|op| p.automatic(db, op));
        let preview = json!({"planId":plan_id,"database":db,"principal":p.id,"nodeId":node.to_string(),"target":intent.target,"digest":hash,
            "requestId":a["requestId"],"statement":text,"parameters":parameter_summary(&input["parameters"]),"parameterCount":input["parameters"].as_array().map_or(0,Vec::len),
            "catalogRevision":database.revision.to_string(),"readIndex":state.index.to_string(),"commandTag":tag,
            "effects":effects(command.as_ref()),"warnings":intent.warnings,"requiredScope":intent.scope,
            "requiredScopes":[Scope::CatalogRead,Scope::Read,intent.scope],
            "writerTerm":role.0.to_string(),"pairEpoch":role.1.map(|e|e.to_string()),
            "approvalRequired":approval,"expiresAt":value::timestamp(value::now()+LIFE.as_nanos() as i64),
            "plannedRows":affected(&tag),"timeoutMs":timeout,"planningMs":millis(started),"noOp":command.is_none()});
        let plan = Plan {
            size: size + encoded_len(&preview) + encoded_len(&input) + encoded_len(&p.requester),
            key: token.key,
            owner: p.id.clone(),
            requester: p.requester.clone(),
            db: db.to_owned(),
            input,
            preview,
            fingerprint: token.fingerprint,
            scope: intent.scope,
            target: intent.target,
            command,
            tag,
            revision: database.revision,
            read_index: state.index,
            writer: role,
            created: Instant::now(),
            automatic: intent.auto.filter(|_| !approval),
            result: None,
            decided: if approval {
                Decision::Waiting
            } else {
                Decision::Approved
            },
        };
        let mut list = plans.0.lock();
        if let Some(old) = list.values().find(|q| q.key == plan.key) {
            if old.fingerprint != plan.fingerprint {
                return Err(Error::new("23505", "request ID already used"));
            }
            return Ok(old.summary());
        }
        if list.len() >= 1024
            || list.values().filter(|q| q.owner == p.id).count() >= 100
            || list.values().map(|q| q.size).sum::<usize>() + plan.size > BUDGET
        {
            return Err(Error::limit("MCP plan storage busy, wait for expiry"));
        }
        let result = plan.summary();
        list.insert(plan_id, plan);
        Ok(result)
    }

    pub async fn execute(&self, p: &Principal, a: &J) -> Result<J> {
        let started = Instant::now();
        let permit = self.acquire(p)?;
        let plan_id = a["planId"].as_str().unwrap().to_owned();
        let db = a["database"].as_str().unwrap();
        let node = self.app.node.config.node_id;
        if !plan_id.starts_with(&format!("plan-{node}-")) {
            return Err(Error::new("WRONG_NODE", "submit on originating writer"));
        }
        let state = self.app.node.read().await?;
        let plans = &self.app.mcp_plans;
        plans.clean();
        let prepared = {
            let mut list = plans.0.lock();
            let q = list.get_mut(&plan_id).ok_or_else(expired)?;
            if q.owner != p.id || db != q.db || a["requestId"] != q.input["requestId"] {
                return Err(Error::forbidden());
            }
            let mut id = p.writer(db, q.scope, &q.target)?;
            id.id = actor(p, db, node);
            if q.decided == Decision::Approved && q.automatic.is_some_and(|op| !p.automatic(db, op))
            {
                return Err(Error::forbidden());
            }
            match q.decided {
                Decision::Denied => return Err(Error::forbidden()),
                Decision::Waiting => {
                    return Err(Error::new(
                        "APPROVAL_REQUIRED",
                        "review and approve on the separate management endpoint",
                    ));
                }
                Decision::Submitted => None,
                Decision::Approved => {
                    let source = state.database(db)?;
                    if q.writer != writer(&self.app, q.scope)?
                        || source.revision != q.revision
                        || source.loaded_at_index > q.read_index
                        || q.command.as_ref().is_some_and(|c| {
                            c.catalog.is_some_and(|rev| {
                                !state.database(&c.db).is_ok_and(|d| {
                                    d.revision == rev && d.loaded_at_index <= q.read_index
                                })
                            })
                        })
                    {
                        return Err(Error::new(
                            "STALE_PLAN",
                            "catalog or writer changed, prepare a new request",
                        ));
                    }
                    q.decided = Decision::Submitted;
                    Some((
                        id,
                        q.command.take(),
                        q.input.clone(),
                        q.tag.clone(),
                        q.preview["planningMs"].clone(),
                        q.writer,
                    ))
                }
            }
        };
        let Some((id, command, input, tag, planning, writer_guard)) = prepared else {
            // Refresh replication evidence for an earlier submission. This must
            // never enqueue the command again, even if the first reply was lost.
            let mut r = self
                .operation(p, &json!({"database":db,"requestId":a["requestId"]}))
                .await?;
            r["replayed"] = json!(true);
            return Ok(r);
        };
        // Finish a submitted write and retain its result even if the caller disconnects.
        let app = self.app.clone();
        let token = statements::statement_token(&id, &input)?;
        tokio::spawn(async move {
            let _permit = permit;
            let r = statements::submit(&app, &id, &input, &tag, command, state, writer_guard).await;
            let mut result = match r {
                Ok(r) => r,
                Err(e) => json!({
                    "requestId": input["requestId"], "state":"REJECTED",
                    "issues":[{"code":management::code(&e),"message":if e.code=="XX000" {"internal error"} else {&e.message}}]
                }),
            };
            let ms = millis(started);
            result["planningMs"] = planning.clone();
            result["originNodeId"] = json!(node.to_string());
            result["executionMs"] = if result["replayed"] == true {
                J::Null
            } else {
                json!(ms + planning.as_f64().unwrap_or_default())
            };
            result["attemptMs"] = json!(ms);
            result["affectedRows"] = json!(result["commandTag"].as_str().and_then(affected));
            delivery(&app, &token.key, &mut result);
            if let Some(q) = app.mcp_plans.0.lock().get_mut(&plan_id) {
                q.result = Some(result.clone());
            }
            tracing::info!(actor=%id.id,plan=%plan_id,state=%result["state"],"MCP change");
            Ok(result)
        }).await.map_err(Error::internal)?
    }

    pub async fn operation(&self, p: &Principal, a: &J) -> Result<J> {
        let lookup = Instant::now();
        let db = a["database"].as_str().unwrap();
        let node = self.app.node.config.node_id;
        if !p
            .grants
            .get(db)
            .is_some_and(|s| s.iter().any(|s| s.changes()))
        {
            return Err(Error::forbidden());
        }
        let req = a["requestId"].as_str().unwrap();
        let id = Identity {
            id: actor(p, db, node),
            role: Access::Writer,
            databases: vec![db.to_owned()],
        };
        let key = Token::new(&id.id, req, &[])?.key;
        if !a["planId"].is_null() || !a["previewPage"].is_null() {
            let plan_id = a["planId"]
                .as_str()
                .ok_or_else(|| Error::invalid("provide planId and previewPage together"))?;
            let page = a["previewPage"]
                .as_u64()
                .ok_or_else(|| Error::invalid("provide planId and previewPage together"))?;
            let plans = self.app.mcp_plans.0.lock();
            let plan = plans
                .get(plan_id)
                .filter(|q| q.created.elapsed() < LIFE && q.key == key && q.owner == p.id)
                .ok_or_else(expired)?;
            p.writer(db, plan.scope, &plan.target)?;
            return plan.page(page as usize);
        }
        let mut result = management::resolve(&self.app, &id, "operation", a).await?;
        let plans = self.app.mcp_plans.0.lock();
        if let Some(plan) = plans
            .values()
            .find(|x| x.key == key && x.created.elapsed() < LIFE)
        {
            p.writer(db, plan.scope, &plan.target)?;
            if let Some(done) = &plan.result {
                if result.is_null() || result["state"] == done["state"] {
                    result = done.clone()
                } else if done["state"] == "PENDING" {
                    result["attemptMs"] = done["attemptMs"].clone();
                }
            } else if plan.decided == Decision::Submitted && result.is_null() {
                result = json!({"requestId":req,"state":"PENDING"});
            }
        }
        if result.is_null() {
            result = json!({"state":"UNKNOWN","requestId":req})
        }
        drop(plans);
        delivery(&self.app, &key, &mut result);
        if result["executionMs"].is_null() {
            result["executionMs"] = J::Null;
            result["timingAvailable"] = json!(false);
        }
        result["originNodeId"] = json!(node.to_string());
        result["lookupMs"] = json!(millis(lookup));
        Ok(result)
    }
}
