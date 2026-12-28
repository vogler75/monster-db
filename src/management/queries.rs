//! The in-memory query log of any node. See [`crate::query_log`].
use super::{App, Error, Identity, J, Result, int, json, metrics, pagination::PAGE_LIMIT, remote};
use crate::{
    query_log::{Entry, Viewer},
    value,
};
use std::sync::Arc;

pub async fn route(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    let n = &app.node;
    let target = match args["nodeId"].as_str() {
        None => n.config.node_id,
        Some(raw) => raw
            .parse()
            .ok()
            .filter(|t| metrics::members(n).contains(t))
            .ok_or_else(|| Error::invalid("unknown node"))?,
    };
    if target == n.config.node_id {
        local(app, id, args)
    } else {
        remote(n, target, id, op, args).await
    }
}

pub fn local(app: &App, id: &Identity, args: &J) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    let first = int(args, "first", 50)?;
    if !(1..=PAGE_LIMIT).contains(&first) {
        return Err(Error::invalid(format!("first must be 1..{PAGE_LIMIT}")));
    }
    let log = &app.node.queries;
    let viewer = Viewer {
        log,
        user: &id.id,
        admin: id.admin(),
        databases: &id.databases,
    };
    let entries = viewer.entries();
    let total = entries.len();
    let found = select(
        entries,
        args["language"].as_str(),
        args["state"].as_str(),
        args["search"].as_str().unwrap_or_default(),
        args["order"].as_str() == Some("SLOWEST"),
    );
    Ok(json!({
        "nodeId": app.node.config.node_id.to_string(),
        "capacity": log.capacity(),
        "totalCount": total,
        "matchCount": found.len(),
        "items": found.iter().take(first).map(|(ms, e)| item(*ms, e)).collect::<Vec<_>>(),
    }))
}

/// Matching statements with their duration, in the requested order.
fn select(
    entries: Vec<Arc<Entry>>,
    language: Option<&str>,
    state: Option<&str>,
    search: &str,
    slowest: bool,
) -> Vec<(f64, Arc<Entry>)> {
    let search = search.trim().to_lowercase();
    let mut found = entries
        .into_iter()
        .rev()
        .filter(|e| language.is_none_or(|l| l == e.origin.language))
        .filter(|e| state.is_none_or(|s| s.eq_ignore_ascii_case(e.state())))
        .filter(|e| {
            let o = &e.origin;
            search.is_empty()
                || [&e.sql, &o.user, &o.database, &o.application, o.source]
                    .iter()
                    .any(|t| t.to_lowercase().contains(&search))
        })
        // A running statement gets slower during the sort, so read it once.
        .map(|e| (e.milliseconds(), e))
        .collect::<Vec<_>>();
    if slowest {
        found.sort_by(|a, b| b.0.total_cmp(&a.0));
    }
    found
}

fn item(ms: f64, e: &Entry) -> J {
    let o = &e.origin;
    let end = e.end();
    let error = end.and_then(|end| end.error.as_ref());
    json!({
        "id": e.id.to_string(),
        "startedAt": value::timestamp(e.started),
        "durationMs": ms,
        "state": e.state().to_uppercase(),
        "statement": e.sql,
        "truncated": e.truncated,
        "parameterCount": e.parameters,
        "rowCount": end.and_then(|end| end.rows).map(|n| n.to_string()),
        "user": o.user,
        "database": o.database,
        "application": Some(&o.application).filter(|a| !a.is_empty()),
        "clientAddress": o.client,
        "language": o.language,
        "source": o.source.to_uppercase(),
        "inTransaction": o.in_transaction,
        "errorCode": error.map(|e| &e.0),
        "errorMessage": error.map(|e| &e.1),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        query_log::{Origin, QueryLog},
        value::Output,
    };

    #[test]
    fn filters_and_orders_statements() {
        let log = QueryLog::new(10);
        let begin = |sql: &str, application: &str| {
            let language = if application == "Report" {
                "PROMQL"
            } else {
                "SQL"
            };
            let origin = Origin {
                application: application.into(),
                language,
                ..Default::default()
            };
            log.begin(origin, sql, 0)
        };
        let done = Ok(Output::command("SELECT 1"));
        let slow = begin("SELECT 'Slow'", "");
        std::thread::sleep(std::time::Duration::from_millis(20));
        slow.finish(&done);
        begin("SELECT 2", "Report").finish(&done);
        begin("SELEC", "").fail(&Error::syntax("no"));
        let viewer = Viewer {
            log: &log,
            user: "",
            admin: true,
            databases: &[],
        };
        let ids = |language, state, search, slowest| {
            select(viewer.entries(), language, state, search, slowest)
                .iter()
                .map(|e| e.1.id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(None, None, "", false), [3, 2, 1]);
        assert_eq!(ids(Some("PROMQL"), None, "", false), [2]);
        assert_eq!(ids(None, None, "", true)[0], 1);
        assert_eq!(ids(None, Some("FAILED"), "", false), [3]);
        assert_eq!(ids(None, Some("SUCCEEDED"), " slow", false), [1]);
        assert_eq!(ids(None, None, "report", false), [2]);
    }
}
