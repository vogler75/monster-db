//! Conflict inspection is scoped to the requested database. A monitor can see
//! delivery health, but never tags, candidates, actor IDs or the table list.
use super::{Error, Identity, J, Replica, Result, Token, database, int, json, str_field};
use crate::{
    active::{Cell, Field, Resolution},
    engine::{Change, Command, Database},
    schema::unsigned_time,
    sql::session::Backend,
    value::timestamp,
};

pub(crate) fn detail(db: &Database, cell: &Cell, f: &Field) -> Result<J> {
    let table = db.table(&cell.table)?;
    let column = &table.schema.columns[cell.column];
    let tags = cell
        .tags(table)?
        .into_iter()
        .map(|(name, value)| json!({"name":name,"value":value}))
        .collect::<Vec<_>>();
    Ok(json!({
        "id":f.fingerprint(cell)?, "table":cell.table,"time":time(cell)?,"tags":tags,
        "field":column.name,"revision":f.revision.to_string(),
        "candidates":f.candidates.iter().map(|v|v.cell(column.kind)).collect::<Vec<_>>(),
    }))
}
fn time(cell: &Cell) -> Result<String> {
    unsigned_time(&cell.key.bytes)
        .map(timestamp)
        .ok_or_else(|| Error::internal("missing conflict timestamp"))
}
fn decision(db: &Database, r: &Resolution) -> Result<J> {
    let column = &db.table(&r.cell.table)?.schema.columns[r.cell.column];
    Ok(json!({
        "requestId":r.request,"conflictId":r.expected,"actor":r.actor,"table":r.cell.table,
        "time":time(&r.cell)?,"field":column.name,"revision":r.revision.to_string(),
        "alternatives":r.alternatives.iter().map(|v|v.cell(column.kind)).collect::<Vec<_>>(),
        "chosen":r.chosen.cell(column.kind),
    }))
}

pub(super) async fn resolve(n: &Replica, id: &Identity, op: &str, args: &J) -> Result<J> {
    let Some(d) = &n.dual else {
        return if op == "activeActive" {
            Ok(J::Null)
        } else {
            Err(Error::invalid("not in active-active mode"))
        };
    };
    if matches!(
        op,
        "activeActive" | "activeActiveChanged" | "setActiveActivePaused" | "declareWriterLost"
    ) {
        if op == "setActiveActivePaused" {
            if !id.cluster_admin() {
                return Err(Error::forbidden());
            }
            let paused = args["paused"]
                .as_bool()
                .ok_or_else(|| Error::invalid("expected pause state"))?;
            n.pause_delivery(paused).await?;
            tracing::info!(actor=%id.id, paused, "active-active replication setting changed");
        }
        if op == "declareWriterLost" {
            if !id.cluster_admin() {
                return Err(Error::forbidden());
            }
            let input = &args["input"];
            let peer = (3 - n.config.node_id).to_string();
            if input["lostNodeId"] != peer.as_str()
                || input["confirmFenced"] != true
                || input["acceptPossibleDataLoss"] != true
            {
                return Err(Error::invalid(
                    "name the other writer, confirm that it is fenced and accept possible data loss",
                ));
            }
            n.declare_peer_lost().await?;
            tracing::warn!(actor=%id.id, peer, "active-active writer declared lost");
        }
        let mut status = n.dual_status(d);
        status["sharedTables"] = json!([]);
        if id.can_read() && id.visible(&n.config.database) {
            let state = n.store.state.load();
            let db = state.database(&n.config.database)?;
            status["sharedTables"] = json!(
                db.tables
                    .iter()
                    .filter(|(_, t)| crate::active::shared(&t.schema))
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>()
            );
            status["databaseId"] = json!(format!("db-{}", n.config.database));
        }
        return Ok(status);
    }
    if op == "activeActiveIncidents" {
        if !id.cluster_admin() {
            return Err(Error::forbidden());
        }
        let first = int(args, "first", 50)?;
        if !(1..=100).contains(&first) {
            return Err(Error::limit("first must be 1 through 100"));
        }
        let state = n.read().await?;
        let incidents = &state.dual.as_ref().unwrap().incidents;
        let after = args["after"].as_str().unwrap_or("");
        return Ok(J::Array(incidents.iter().filter(|(k,_)|k.as_str()>after).take(first).map(|(key,item)| {
            let versions=item.versions.iter().map(|v|json!({
                "writer":v.writer.to_string(),"sequence":v.sequence.to_string(),"fingerprint":v.fingerprint
            })).collect::<Vec<_>>();
            json!({"id":key,"producer":item.producer,"requestId":item.request_id,"versions":versions})
        }).collect()));
    }
    if op == "activeActiveBatch" {
        if !id.can_read() {
            return Err(Error::forbidden());
        }
        return Ok(json!(
            n.await_batch(str_field(args, "token")?, int(args, "waitMs", 0)?)
                .await?
        ));
    }
    let input = if op == "resolveActiveActive" {
        &args["input"]
    } else {
        args
    };
    let snapshot = n.read().await?;
    let db = database(&snapshot, id, str_field(input, "databaseId")?)?;
    let j = snapshot.dual.as_ref().unwrap();
    if op == "resolveActiveActive" {
        if !id.admin() {
            return Err(Error::forbidden());
        }
        let request = str_field(input, "requestId")?;
        Token::new(&id.id, request, &[])?;
        let expected = str_field(input, "conflictId")?;
        let idx = int(input, "candidateIndex", usize::MAX)?;
        if let Some(prior) = j.decisions.get(request) {
            if prior.cell.database != db.name
                || prior.expected != expected
                || prior.actor != id.id
                || prior.candidate_index != idx
            {
                return Err(Error::new(
                    "23505",
                    "resolution ID reused with different content",
                ));
            }
            return decision(db, prior);
        }
        let (cell, field) = j
            .disputed()
            .find(|(cell, field)| {
                cell.database == db.name
                    && field.fingerprint(cell).is_ok_and(|hash| hash == expected)
            })
            .ok_or_else(Error::conflict)?;
        let chosen = field
            .candidates
            .get(idx)
            .ok_or_else(|| Error::invalid("candidate index outside conflict"))?;
        let r = Resolution {
            request: request.into(),
            actor: id.id.clone(),
            cell: cell.clone(),
            expected: expected.into(),
            revision: field.revision + 1,
            alternatives: field.candidates.clone(),
            chosen: chosen.clone(),
            candidate_index: idx,
        };
        let response = decision(db, &r)?;
        n.decide(Command::new(
            &db.name,
            snapshot.index,
            vec![Change::Resolve(Box::new(r))],
        ))
        .await?;
        tracing::info!(actor=%id.id,"resolved active-active field conflict");
        return Ok(response);
    }
    let first = int(input, "first", 50)?;
    if !(1..=100).contains(&first) {
        return Err(Error::limit("first must be 1 through 100"));
    }
    let mut after = input["after"].as_str().map(str::to_owned);
    let history = op == "activeActiveResolutions";
    let name = db.name.clone();
    tokio::task::spawn_blocking(move || {
        let j = snapshot.dual.as_ref().unwrap();
        let db = snapshot.database(&name)?;
        let mut rows = Vec::new();
        if history {
            for (key, r) in &j.decisions {
                if r.cell.database != name {
                    continue;
                }
                if let Some(cursor) = &after {
                    if key == cursor {
                        after = None;
                    }
                    continue;
                }
                rows.push(decision(db, r)?);
                if rows.len() == first {
                    break;
                }
            }
        } else {
            for (key, field) in j.disputed() {
                if key.database != name {
                    continue;
                }
                if let Some(cursor) = &after {
                    if key_match(key, field, cursor)? {
                        after = None;
                    }
                    continue;
                }
                rows.push(detail(db, key, field)?);
                if rows.len() == first {
                    break;
                }
            }
        }
        if after.is_some() {
            return Err(Error::invalid("stale conflict cursor, restart pagination"));
        }
        Ok(J::Array(rows))
    })
    .await
    .map_err(Error::internal)?
}
fn key_match(cell: &Cell, field: &Field, key: &str) -> Result<bool> {
    Ok(field.fingerprint(cell)? == key)
}
