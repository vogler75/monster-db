//! A monitor can see delivery health, but never the table list.
use super::{Error, Identity, J, Replica, Result, int, json, str_field};
use crate::sql::session::Backend;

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
            status["sharedTables"] = json!(db.tables.keys().collect::<Vec<_>>());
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
    Err(Error::internal("unknown active-active operation"))
}
