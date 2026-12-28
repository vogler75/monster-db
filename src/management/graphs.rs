//! The GraphQL and MCP surfaces use the same snapshot reader, planner and
//! durable receipt. A dry run never submits a command, even for first use.
use super::{
    App, Backend, Error, Identity, J, Result, State, Token, database, engine, json, receipt,
    str_field, value,
};
use crate::{
    graph::{
        self,
        edits::{Edit, Registry},
        resolve,
    },
    sql::syntax::{self, Sql},
};
use std::time::Instant;

// GraphQL request IDs can be reused independently in different databases.
// MCP supplies its existing credential/database/node namespace instead.
pub(super) fn scoped(id: &Identity, database: &str) -> Result<Identity> {
    id.check(
        database
            .strip_prefix("db-")
            .ok_or_else(|| Error::invalid("invalid database ID"))?,
    )?;
    let mut scoped = id.clone();
    scoped.id = format!("graph/{}/{}/{database}", id.id.len(), id.id);
    Ok(scoped)
}
pub(super) fn merge(out: &mut J, mut report: J) {
    // Leave the catalog revision in the standard receipt. Graph revisions
    // are opaque strings, including after an active/active reconciliation.
    if let Some(keys) = report["resolvedIds"].as_object() {
        let list = keys
            .iter()
            .map(|(k, v)| json!({"key":k,"id":v}))
            .collect::<Vec<_>>();
        report["ids"] = json!(list);
    }
    out["graph"] = report;
}

pub async fn read(app: &App, id: &Identity, op: &str, a: &J, secret: [u8; 32]) -> Result<J> {
    let s = app.node.read().await?;
    let op = op.to_owned();
    let id = id.clone();
    let args = a.clone();
    graph::worker::run(s.setting(0, "QUERY_TIMEOUT_MS", 30_000), move || {
        let db = database(&s, &id, str_field(&args, "databaseId")?)?;
        resolve::read(db, &id, &op, &args, Some(&secret))
    })
    .await
}

fn plan(s: &State, id: &Identity, op: &str, a: &J) -> Result<(engine::Command, J)> {
    let db = database(s, id, str_field(a, "databaseId")?)?;
    let index = s.index;
    let (mut command, report) = match op {
        "createGraph" => {
            if a["expectedRevision"] != "ABSENT" {
                return Err(Error::invalid("create requires expectedRevision ABSENT"));
            }
            let Sql::CreateGraph(p) = syntax::one(str_field(a, "statement")?)? else {
                return Err(Error::invalid("expected CREATE PROPERTY GRAPH"));
            };
            if db.graphs.contains_key(&p.name) {
                return Err(Error::new("42P07", "graph already exists"));
            }
            let cmd = graph::create_graph(db, index, &p)?;
            let [engine::Change::Graph(c)] = &cmd.changes[..] else {
                unreachable!()
            };
            let info = json!({"graphId":p.name,"definitionId":c.id,"revision":"1","created":true,"ddl":p.ddl(),"warnings":[]});
            (cmd, info)
        }
        "dropGraph" => {
            let d = db.graph(str_field(a, "graphId")?)?;
            let revision = Registry::load(db)?.graph_revision(d)?;
            if str_field(a, "expectedRevision")? != revision
                || str_field(a, "definitionId")? != d.id
            {
                return Err(Error::conflict());
            }
            (
                graph::drop_graph(db, index, d.name())?,
                json!({"graphId":d.name(),"definitionId":d.id,"revision":revision,"created":false,"ddl":format!("DROP PROPERTY GRAPH {}",graph::ident(d.name())),"warnings":[]}),
            )
        }
        _ => {
            let mut input = a.clone();
            for key in ["databaseId", "requestId", "dryRun"] {
                input.as_object_mut().unwrap().remove(key);
            }
            let edit: Edit = resolve::typed(&input)?;
            return edit.plan(db, index, value::now());
        }
    };
    if let engine::Change::Graph(c) = &mut command.changes[0] {
        c.report = Some(report.to_string());
    }
    Ok((command, report))
}

pub async fn change(
    app: &App,
    id: &Identity,
    op: &str,
    input: &J,
    preview: bool,
    cancel: Option<&tokio_util::sync::CancellationToken>,
) -> Result<J> {
    let start = Instant::now();
    if !id.can_write()
        || (matches!(op, "createGraph" | "dropGraph") || input["createIfMissing"] == true)
            && !id.admin()
    {
        return Err(Error::forbidden());
    }
    app.node.allow_write().map_err(Error::public_write_gate)?;
    let dry = preview || input["dryRun"] == true;
    let req = str_field(input, "requestId")?;
    let payload = serde_json::to_vec(&(op, input)).map_err(Error::internal)?;
    if payload.len() > 1024 * 1024 {
        return Err(Error::limit("graph batch exceeds 1 MiB"));
    }
    let token = Token::new(&id.id, req, &payload)?;
    let s = app.node.read().await?;
    database(&s, id, str_field(input, "databaseId")?)?;
    let mut result = if !dry && let Some(previous) = s.receipt(&token, value::now()) {
        receipt(
            req,
            match previous {
                Ok(applied) => app.node.wait_delivery(applied).await,
                Err(e) => Err(e),
            },
        )
    } else {
        let user = id.clone();
        let data = input.clone();
        let name = op.to_owned();
        let task = graph::worker::run(s.setting(0, "QUERY_TIMEOUT_MS", 30_000), move || {
            plan(&s, &user, &name, &data)
        })
        .await;
        match task {
            Ok((_, report)) if dry => {
                let mut out = json!({"state":"PREVIEW","requestId":req,"issues":[]});
                merge(&mut out, report);
                out
            }
            Ok((mut cmd, _)) => {
                if cancel.is_some_and(|c| c.is_cancelled()) {
                    return Err(Error::new(
                        "57014",
                        "graph change cancelled before submission",
                    ));
                }
                cmd.token = Some(token);
                receipt(req, app.node.commit(cmd).await)
            }
            Err(e) if matches!(e.code.as_str(), "42501" | "XX000") => return Err(e),
            Err(e) => receipt(req, Err(e)),
        }
    };
    result["elapsedMs"] = json!(start.elapsed().as_secs_f64() * 1000.);
    tracing::info!(actor=%id.id, operation=op, state=?result["state"], "graph change");
    Ok(result)
}
