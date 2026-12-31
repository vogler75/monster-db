//! Discovery reads the same catalog as SQL, including objects outside the UI tree.
use super::{
    App, Error, J, Principal, Result, Scope, Server, VERSION, encoded_len, json, management, value,
};
use crate::{
    auth::Identity,
    config::{Access, Config},
    engine::Database,
    influx::names::{InfluxName, Target},
    management::{catalog, pagination},
    sql::session::Backend,
};
use std::collections::BTreeMap;

pub fn mode(c: &Config) -> &'static str {
    if c.dual() {
        "ACTIVE_ACTIVE"
    } else if c.pair() {
        "ACTIVE_PASSIVE"
    } else if c.single() {
        "STANDALONE"
    } else {
        "MAJORITY"
    }
}
pub fn warnings(app: &App) -> Vec<&'static str> {
    let n = &app.node;
    if n.pair.is_some() && n.allow_write().is_err() {
        vec!["Local passive snapshot. It can lag the active writer."]
    } else if let Some(d) = &n.dual {
        let v = n.dual_status(d);
        if v["state"] != "VERIFIED"
            || v["connected"] != true
            || v["positions"] != v["verifiedPositions"]
        {
            vec!["Local writer snapshot. Peer data may be missing or unverified."]
        } else {
            vec![]
        }
    } else if !n.status().ready {
        vec!["Local diagnostics only. A current majority is not established."]
    } else {
        vec![]
    }
}
pub async fn status(app: &App, p: &Principal) -> Result<J> {
    let n = &app.node;
    let s = n.status();
    // A leader can remain locally healthy throughout a partition. Health alone
    // is not evidence that it can currently serve a linearizable request.
    let majority = !n.config.single() && n.pair.is_none() && n.dual.is_none();
    let quorum =
        !majority || (s.leader_id.is_some() && n.read().await.is_ok() && n.status().term == s.term);
    let ready = quorum && s.ready;
    let state = n.store.state.load();
    let dual = n.dual.as_ref().map(|d| n.dual_status(d));
    let pair = n.pair.as_ref().map(|p| n.view_pair(p));
    let writer = if let Some(v) = &pair {
        v["activeNodeId"].clone()
    } else {
        json!(s.leader_id.filter(|_| quorum).map(|id| id.to_string()))
    };
    let local_id = s.node_id.to_string();
    let writable = ready
        && writer == local_id
        && pair.as_ref().is_none_or(|v| v["writable"] == true)
        && dual.as_ref().is_none_or(|v| v["acceptingWrites"] == true);
    let ddl = writable
        && dual
            .as_ref()
            .is_none_or(|v| v["connected"] == true && v["catalogOwnerId"] == local_id);
    Ok(
        json!({"version":VERSION,"dialect":format!("MonsterDB {VERSION}"),"mode":mode(&n.config),"ready":ready,"writerNodeId":writer,
        "nodeWritable":writable,"catalogWritable":ddl,"catalogOwnerId":dual.as_ref().map(|v|&v["catalogOwnerId"]),
        "grants":p.grants,"databaseTargets":p.lifecycle.iter().map(|(db,action,target)|json!({"database":db,"scope":action,"target":target})).collect::<Vec<_>>(),
        "monitor":p.monitor,"languages":["SQL","INFLUXQL","PROMQL"],"warnings":if quorum{warnings(app)}else{vec!["No current majority. Reads and changes require a quorum."]},
        "limits":{"maxRows":state.setting(0,"MAX_QUERY_ROWS",100_000).min(super::MAX_ROWS as u64),
        "timeoutMs":state.setting(0,"QUERY_TIMEOUT_MS",30_000).min(30000),"changeTimeoutMs":state.setting(0,"QUERY_TIMEOUT_MS",30_000).min(50000),
        "maxPageSize":pagination::PAGE_LIMIT,"maxResultBytes":super::MAX_RESULT,"maxStatementBytes":256<<10,
        "requestRetentionSeconds":crate::engine::REQUEST_RETENTION,"jobsPerPrincipal":2,"jobsPerNode":8}}),
    )
}

pub async fn replication(app: &App) -> Result<J> {
    let n = &app.node;
    let s = n.status();
    let mut r = json!({"ready":s.ready,"role":s.role,"appliedIndex":s.applied_index.to_string(),"commitIndex":s.commit_index.to_string()});
    if let Some(d) = &n.dual {
        let v = n.dual_status(d);
        for k in [
            "state",
            "peerId",
            "connected",
            "enrolled",
            "acceptingWrites",
            "catalogOwnerId",
            "paused",
            "positions",
            "peerPositions",
            "verifiedPositions",
            "queuedBytes",
            "queuedBatches",
            "requireTwoCopies",
            "lastContact",
            "olderSqlRowsSkipped",
        ] {
            r[k] = v[k].clone();
        }
        r["clockWarning"] = json!(!v["clockWarning"].is_null());
    } else if n.pair.is_some() {
        let id = Identity {
            id: "__mdb_mcp_monitor".into(),
            role: Access::Monitor,
            databases: vec![],
        };
        let v = management::resolve(app, &id, "redundancy", &J::Null).await?;
        for k in [
            "state",
            "role",
            "epoch",
            "lagEntries",
            "writable",
            "activeNodeId",
            "localAppliedIndex",
            "peerAppliedIndex",
            "lastContact",
            "requireTwoCopies",
            "snapshotBytes",
            "snapshotTotal",
            "lastVerifiedIndex",
            "localDurableIndex",
            "peerDurableIndex",
        ] {
            r[k] = v[k].clone();
        }
    } else if !n.config.single() {
        // A read barrier gives quorum evidence without forwarding an MCP identity.
        let current = n.read().await.is_ok() && n.status().term == s.term && s.leader_id.is_some();
        r["quorum"] = json!(if current { "AVAILABLE" } else { "UNAVAILABLE" });
        r["ready"] = json!(current && s.ready);
        r["leaderId"] = json!(s.leader_id.filter(|_| current).map(|id| id.to_string()));
        r["voters"] = json!(s.voters.iter().map(u64::to_string).collect::<Vec<_>>());
        r["term"] = json!(s.term.to_string());
    }
    let notes = if r["quorum"] == "UNAVAILABLE" {
        vec!["Local diagnostics only. A current majority is not established."]
    } else {
        warnings(app)
    };
    Ok(json!({"mode":mode(&n.config),"replication":r,"warnings":notes}))
}

fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
fn mapping(m: &InfluxName, detail: bool) -> J {
    let mut out =
        json!({"kind":"INFLUX_DATABASE","id":m.id,"name":m.name,"quotedName":quote(&m.name)});
    out["target"] = match &m.target {
        Target::Database => json!({"kind":"DATABASE","readOnly":false}),
        Target::Table(t) => json!({"kind":"TABLE","table":t,"readOnly":false}),
        Target::Query(q) => {
            if detail {
                json!({"kind":"QUERY","sql":q.sql,"dependencies":q.relations,"readOnly":true,
            "columns":q.columns.iter().map(|c|json!({"name":c.name,"dataType":c.kind.api(),"role":c.role})).collect::<Vec<_>>()})
            } else {
                json!({"kind":"QUERY","readOnly":true})
            }
        }
    };
    out
}

fn describe(db: &Database, kind: &str, name: &str, dual: bool) -> Result<J> {
    let mut j = match kind {
        "GRAPH" => crate::graph::resolve::graph_info(db, db.graph(name)?, None)?,
        "SQL_VIEW" => {
            let v = &db.sql_views[name];
            let schema = v.schema();
            json!({"id":v.id,"revision":v.revision.to_string(),"definition":v.sql,"readOnly":true,"dependencies":v.relations,
                "columns":(0..v.columns.len()).map(|i|catalog::col(&schema,i)).collect::<Vec<_>>()})
        }
        "MEASUREMENT" => {
            let v = &db.views[name];
            let schema = &db.table(&v.table)?.schema;
            let mut j = catalog::view(db, v)?;
            j["sourceTable"] = json!(v.table);
            j["timeColumn"] = json!(schema.columns[v.time].name);
            j["columns"] = json!(
                (0..schema.columns.len())
                    .map(|i| catalog::col(schema, i))
                    .collect::<Vec<_>>()
            );
            if let Some(join) = &v.join {
                j["lookup"]["sourceTable"] = json!(join.table);
            }
            j
        }
        "INFLUX_DATABASE" => mapping(&db.influx[name], true),
        "EXTERNAL" => catalog::external(db, &db.external[name]),
        _ => catalog::table(db, table(db, name)?, dual),
    };
    j["kind"] = json!(kind);
    j["name"] = json!(name);
    j["quotedName"] = json!(quote(name));
    Ok(j)
}

type Entry<'a> = (&'static str, &'a str, &'a str);
fn objects<'a>(db: &'a Database, a: &J, detail: bool) -> Result<Vec<Entry<'a>>> {
    let prefix = a["prefix"].as_str().unwrap_or("");
    let kind = a["kind"].as_str();
    let ids = a["ids"].as_array();
    let name = a["name"].as_str();
    if detail && name.is_some() == ids.is_some() {
        return Err(Error::invalid("specify either name or ids"));
    }
    let mut all = Vec::new();
    for t in db
        .tables
        .values()
        .filter(|t| !crate::graph::internal(&t.schema))
        .chain(crate::archive::mounted(db).map(|x| &x.catalog))
    {
        let s = &t.schema;
        all.push((
            if s.series {
                "TIME_SERIES"
            } else {
                "RELATIONAL"
            },
            s.name.as_str(),
            s.id.as_str(),
        ));
    }
    for t in db.external.values() {
        all.push(("EXTERNAL", &t.schema.name, &t.schema.id));
    }
    for g in db.graphs.values() {
        all.push(("GRAPH", g.name(), g.id.as_str()))
    }
    for v in db.sql_views.values() {
        all.push(("SQL_VIEW", v.name.as_str(), v.id.as_str()))
    }
    for v in db.views.values() {
        all.push(("MEASUREMENT", v.name.as_str(), v.id.as_str()))
    }
    for v in db.influx.values() {
        all.push(("INFLUX_DATABASE", v.name.as_str(), v.id.as_str()))
    }
    let mut out = Vec::new();
    for (k, n, id) in all {
        if !n.starts_with(prefix)
            || kind.is_some_and(|s| s != k)
            || name.is_some_and(|s| s != n)
            || ids.is_some_and(|v| !v.iter().any(|s| s == id))
        {
            continue;
        }
        out.push((k, n, id));
    }
    if detail {
        if name.is_some() && out.len() > 1 {
            return Err(Error::invalid("ambiguous object name, include kind"));
        }
        if out.len() != ids.map_or(1, Vec::len) {
            return Err(Error::new(
                "42P01",
                "unknown or duplicate object, refresh discovery",
            ));
        }
    }
    Ok(out)
}

fn signature(db: &Database, k: &str, n: &str, id: &str) -> Result<J> {
    let mut item = json!({"kind":k,"id":id,"name":n,"quotedName":quote(n)});
    if matches!(k, "RELATIONAL" | "TIME_SERIES" | "EXTERNAL") {
        let (schema, rows) = if let Some(t) = db.external.get(n) {
            item["readOnly"] = json!(true);
            (&t.schema, t.rows)
        } else {
            let t = table(db, n)?;
            (&t.schema, t.rows)
        };
        item["estimatedRows"] = json!(rows.to_string());
        item["signature"] = json!(
            schema
                .columns
                .iter()
                .map(|c| json!([c.name, c.kind.api(), c.role, c.nullable]))
                .collect::<Vec<_>>()
        );
    }
    if k == "INFLUX_DATABASE" {
        item = mapping(&db.influx[n], false);
    }
    Ok(item)
}

fn table<'a>(db: &'a Database, name: &str) -> Result<&'a crate::table::Table> {
    if name == crate::graph::REGISTRY {
        return Err(Error::missing(name));
    }
    if let Some(archive) = crate::archive::mounted(db)
        && archive.catalog.schema.name == name
    {
        return Ok(&archive.catalog);
    }
    db.table(name)
}

fn storage(db: &Database, a: &J) -> Result<J> {
    let name = a["table"].as_str().unwrap();
    if let Some(t) = db.external.get(name) {
        if a["within"].is_string() || a["histogram"] == true {
            return Err(Error::unsupported(
                "external table storage is reported for the whole file",
            ));
        }
        return Ok(
            json!({"table":name,"tableId":t.schema.id,"tagIndex":"NOT_APPLICABLE",
            "physical":{"segments":"1","compressedBytes":t.identity.bytes.to_string(),"storedRows":t.rows.to_string(),
            "minTime":null,"maxTime":null,"within":null,"note":"External file metadata recorded at creation."},
            "logical":{"estimatedTableRows":t.rows.to_string()}}),
        );
    }
    let t = table(db, name)?;
    let range = a["within"]
        .as_str()
        .map(management::files::days)
        .transpose()?;
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut count = 0u64;
    let mut lo = None::<i64>;
    let mut hi = None::<i64>;
    for file in db.segments(t) {
        if let Some(period) = &range
            && !file.bounds.is_some_and(|(start, end)| {
                start.div_euclid(crate::schema::DAY) <= *period.end()
                    && end.div_euclid(crate::schema::DAY) >= *period.start()
            })
        {
            continue;
        }
        rows += file.rows as u64;
        bytes += file.bytes;
        count += 1;
        if let Some((x, y)) = file.bounds {
            lo = Some(lo.map_or(x, |v| v.min(x)));
            hi = Some(hi.map_or(y, |v| v.max(y)));
        }
    }
    let tag_index = if t.runs.is_empty() {
        "NOT_APPLICABLE"
    } else {
        match t.directory.get() {
            None => "PENDING",
            Some(None) => "SCAN",
            Some(Some(_)) => "READY",
        }
    };
    Ok(
        json!({"table":t.schema.name,"tableId":t.schema.id,"tagIndex":tag_index,
        "physical":{"segments":count.to_string(),"compressedBytes":bytes.to_string(),"storedRows":rows.to_string(),
        "minTime":lo.map(value::timestamp),"maxTime":hi.map(value::timestamp),"within":a["within"],
        "note":"Whole files touching the interval. Includes physical versions, excludes unflushed data."},
        "logical":{"estimatedTableRows":t.rows.to_string()}}),
    )
}
impl Server {
    /// Build JSON for just this page. A table can have up to 1,024 columns.
    /// Rendering every signature before page one is expensive on large catalogs.
    fn list<T>(
        &self,
        id: &Identity,
        a: &J,
        revision: String,
        items: &[T],
        render: impl Fn(&T) -> Result<J>,
    ) -> Result<J> {
        let scope = json!([
            "mcp-catalog",
            revision,
            a["database"],
            a["kind"],
            a["prefix"]
        ])
        .to_string();
        let mut args = json!({"first":a["pageSize"].as_u64().unwrap_or(100),"after":a["cursor"]});
        let (range, mut info) =
            pagination::page(id, &scope, items.len(), &args, Some(&self.secret))?;
        let mut page = Vec::new();
        let mut size = 0;
        for entry in &items[range] {
            let item = render(entry)?;
            size += encoded_len(&item) + 1;
            if size > super::MAX_RESULT - 4096 {
                if page.is_empty() {
                    return Err(Error::limit("catalog entry exceeds the MCP page budget"));
                }
                args["first"] = json!(page.len());
                (_, info) = pagination::page(id, &scope, items.len(), &args, Some(&self.secret))?;
                break;
            }
            page.push(item);
        }
        Ok(json!({"items":page,"catalogRevision":revision,"pageInfo":info}))
    }

    pub async fn catalog(&self, p: &Principal, name: &str, a: &J) -> Result<J> {
        let _slots = self.acquire(p)?;
        let state = self.app.node.read().await?;
        if name == "list_databases" {
            let dbs = state
                .databases
                .values()
                .filter(|d| p.allows(&d.name, Scope::CatalogRead))
                .collect::<Vec<_>>();
            let revisions = dbs
                .iter()
                .map(|db| (&db.name, (db.loaded_at_index, db.revision)))
                .collect::<BTreeMap<_, _>>();
            let revision =
                crate::auth::token_hash(&serde_json::to_vec(&revisions).map_err(Error::internal)?);
            let id = Identity {
                id: p.id.clone(),
                role: Access::Reader,
                databases: p.grants.keys().cloned().collect(),
            };
            return self.list(&id, a, revision, &dbs, |db| {
                Ok(json!({
                    "id":db.id(), "name":db.name, "catalogRevision":db.revision.to_string(),
                    "defaultInfluxRouting":if db.influx.contains_key(&db.name){"OVERRIDDEN"}else{"DATABASE"},
                    "influxNames":db.influx.values().take(100).map(|m|mapping(m,false)).collect::<Vec<_>>(),
                    "influxNamesTruncated":db.influx.len()>100,
                }))
            });
        }
        let dbname = a["database"].as_str().unwrap();
        let scope = if name == "get_storage_summary" {
            Scope::Read
        } else {
            Scope::CatalogRead
        };
        let id = p.reader(dbname, scope)?;
        let db = state.database(dbname)?;
        if name == "get_storage_summary" {
            let mut out = storage(db, a)?;
            if a["histogram"] == true {
                out["logical"]["histogram"] = management::resolve(
                    &self.app,
                    &id,
                    "rowHistogram",
                    &json!({"tableId":out["tableId"],"within":a["within"]}),
                )
                .await?;
            }
            return Ok(out);
        }
        let detail = name == "describe_object";
        let entries = objects(db, a, detail)?;
        let revision = db.revision.to_string();
        if detail {
            let mut size = 0;
            let mut values = Vec::with_capacity(entries.len());
            for (k, n, _) in entries {
                let item = if k == "GRAPH" && p.allows(dbname, Scope::Read) {
                    let d = db.clone();
                    let graph = n.to_owned();
                    let mut out = crate::graph::worker::run(
                        state.setting(0, "QUERY_TIMEOUT_MS", 30_000),
                        move || {
                            let registry = crate::graph::edits::Registry::load(&d)?;
                            crate::graph::resolve::graph_info(&d, d.graph(&graph)?, Some(&registry))
                        },
                    )
                    .await?;
                    out["kind"] = json!("GRAPH");
                    out
                } else {
                    describe(db, k, n, state.dual.is_some())?
                };
                size += encoded_len(&item) + 1;
                if size > super::MAX_RESULT - 4096 {
                    return Err(Error::limit("description too large, request fewer IDs"));
                }
                values.push(item);
            }
            return Ok(json!({"catalogRevision":revision,"items":values}));
        }
        // Keep the public revision numeric, but bind continuation to this
        // incarnation even across DROP DATABASE followed by CREATE DATABASE.
        let scope = format!("{}-{revision}", db.loaded_at_index);
        let mut out = self.list(&id, a, scope, &entries, |&(kind, name, id)| {
            signature(db, kind, name, id)
        })?;
        out["catalogRevision"] = json!(revision);
        Ok(out)
    }
}
