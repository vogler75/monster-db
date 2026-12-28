//! Authorized, owner-local snapshot jobs. A successful handle may outlive its HTTP call.
use super::{
    CancellationToken, Error, J, Principal, Result, Scope, Server, catalog, encoded_len, json,
};
use crate::{influx, management::jobs, sql::syntax};
use sqlparser::ast::Statement;
use std::time::{Duration, Instant};
use tokio::time::sleep;

fn influx_name(name: &str) -> String {
    format!("\"{}\"", name.replace('\\', "\\\\").replace('"', "\\\""))
}
fn tags(a: &J) -> Result<String> {
    let tag = a["tag"].as_str().unwrap();
    let measurement = a["measurement"].as_str().unwrap();
    for x in [tag, measurement] {
        crate::schema::validate_name(x)?;
    }
    let mut sql = format!(
        "SHOW TAG VALUES FROM {} WITH KEY = {}",
        influx_name(measurement),
        influx_name(tag)
    );
    if let Some(prefix) = a["prefix"].as_str() {
        let regex = regex::escape(prefix).replace('/', "\\/");
        sql.push_str(&format!(" WHERE {} =~ /^{regex}/", influx_name(tag)));
    }
    Ok(sql)
}
fn plan(rows: &J, analyze: bool) -> J {
    let mut steps = Vec::new();
    let mut omitted = false;
    for row in rows.as_array().into_iter().flatten() {
        let Some(text) = row[1].as_str() else {
            continue;
        };
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            if steps.len() >= 200 {
                omitted = true;
                break;
            }
            let raw = line.trim();
            let operator = raw.split([':', ' ', '(']).next().unwrap_or("");
            let detail = |s: &str, end: char| {
                raw.split_once(s).map(|(_, r)| {
                    r.split(end)
                        .next()
                        .unwrap_or("")
                        .trim_end_matches(']')
                        .chars()
                        .take(256)
                        .collect::<String>()
                })
            };
            let metric = |s: &str| detail(s, ',');
            steps.push(json!({"planType":row[0],"depth":(line.len()-line.trim_start().len())/2,
                "operator":operator.chars().take(128).collect::<String>(),
                "selectedBy":detail("selected_by=[",']'),"filter":detail("filter=",','),
                "outputRows":metric("output_rows="),"workerTime":metric("read_time=").or_else(||metric("elapsed_compute="))}));
        }
    }
    json!({"analyze":analyze,"operators":steps,"operatorsTruncated":omitted,
        "note":"Raw plan text is in rows. Parallel operator times can exceed executionMs."})
}
impl Server {
    pub async fn run(
        &self,
        p: &Principal,
        name: &str,
        mut a: J,
        cancel: &CancellationToken,
    ) -> Result<J> {
        let start = Instant::now();
        let db = a["database"].as_str().unwrap().to_owned();
        let id = p.reader(&db, Scope::Read)?;
        let permits = self.acquire(p)?;
        if name == "get_tag_values" {
            a["statement"] = json!(tags(&a)?);
            a["language"] = json!("INFLUXQL");
        }
        let lang = a["language"].as_str().unwrap_or("SQL").to_owned();
        let statement = a["statement"].as_str().unwrap();
        if statement.len() > 256 << 10 {
            return Err(Error::limit("statement over 256 KiB"));
        }
        if lang != "PROMQL" && !a["evaluationTime"].is_null() {
            return Err(Error::invalid("evaluationTime requires PromQL"));
        }
        if lang != "INFLUXQL" && !a["influxDatabase"].is_null() {
            return Err(Error::invalid("influxDatabase requires InfluxQL"));
        }
        match lang.as_str() {
            "SQL" => {
                let parsed = syntax::one(statement)?;
                if !parsed.read_only() {
                    return Err(Error::new("25006", "use prepare_change for SQL changes"));
                }
                if name == "explain_sql" {
                    if !matches!(parsed.statement(), Some(Statement::Query(_))) {
                        return Err(Error::invalid("supply the SELECT without EXPLAIN"));
                    }
                    let analyze = a["analyze"] == true;
                    a["statement"] = json!(format!(
                        "EXPLAIN {}{statement}",
                        if analyze { "ANALYZE " } else { "" }
                    ));
                    a["analyze"] = json!(analyze);
                } else if let Some(Statement::Explain { analyze, .. }) = parsed.statement() {
                    a["analyze"] = json!(analyze);
                }
            }
            "INFLUXQL" => influx::check_single(statement)?,
            "PROMQL" => {}
            _ => return Err(Error::invalid("unknown query language")),
        }
        a["requestId"] = json!(uuid::Uuid::new_v4().simple().to_string());
        a["language"] = json!(lang);
        a["databaseId"] = json!(format!("db-{db}"));
        let (max, timeout) = {
            let s = self.app.node.store.state.load();
            (
                s.setting(0, "MAX_QUERY_ROWS", 100_000),
                s.setting(0, "QUERY_TIMEOUT_MS", 30_000),
            )
        };
        if a["maxRows"].is_null() {
            a["maxRows"] = json!(max.min(1000));
        }
        if a["timeoutMs"].is_null() {
            a["timeoutMs"] = json!(timeout.min(10000));
        }
        let mut job = jobs::start_mcp(&self.app, &id, &a, permits, start).await?;
        let key = json!({"id":job["id"]});
        let mut delay = 2;
        while job["state"] == "RUNNING" && start.elapsed() < Duration::from_millis(super::WAIT_MS) {
            tokio::select! {
                _=cancel.cancelled()=>{jobs::local(&self.app,&id,"cancelQuery",&key)?;return Err(Error::new("57014","MCP request cancelled"));}
                _=sleep(Duration::from_millis(delay))=>{}
            }
            delay = (delay * 2).min(40);
            job = jobs::local(&self.app, &id, "queryJob", &key)?;
        }
        a["handle"] = key["id"].clone();
        self.page(p, &a, false)
    }

    pub fn page(&self, p: &Principal, a: &J, cancel: bool) -> Result<J> {
        let id = p.reader(a["database"].as_str().unwrap(), Scope::Read)?;
        let handle = a["handle"].as_str().unwrap();
        if !handle.starts_with(&format!("job-{}-", self.app.node.config.node_id)) {
            return Err(Error::new("WRONG_NODE", "use the originating node"));
        }
        let mut args =
            json!({"id":handle,"first":a["pageSize"].as_u64().unwrap_or(100),"after":a["cursor"]});
        let mut out = jobs::local(
            &self.app,
            &id,
            if cancel { "cancelQuery" } else { "queryJob" },
            &args,
        )?;
        if out.is_null() || out["state"] == "EXPIRED" {
            return Err(Error::new(
                "JOB_EXPIRED",
                "job expired or owner restarted, request a new snapshot",
            ));
        }
        out["handle"] = json!(handle);
        // A healed partition does not refresh rows in an earlier snapshot.
        // Keep original warnings for every page and report current health too.
        let current = catalog::warnings(&self.app);
        let mut warnings = out["snapshotWarnings"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for warning in &current {
            if !warnings.iter().any(|w| w == *warning) {
                warnings.push(json!(warning));
            }
        }
        out["currentWarnings"] = json!(current);
        out["warnings"] = J::Array(warnings);
        if out["state"] == "RUNNING" {
            out["pollAfterMs"] = json!(200);
        }
        if out["state"] == "FAILED" {
            out["error"] = out["issue"].clone();
            out["error"]["help"] = json!(super::help::INDEX);
        }
        if out["state"] != "SUCCEEDED" || cancel {
            return Ok(out);
        }
        loop {
            let page = jobs::local(&self.app, &id, "queryPage", &args)?;
            let n = page["rows"].as_array().unwrap().len();
            if encoded_len(&page) > super::MAX_RESULT - 4096 {
                if n <= 1 {
                    // The statement ran successfully. Keep its job timing and read
                    // index even when a value cannot fit on a single page.
                    out["error"] = json!({
                        "code":"LIMIT_EXCEEDED",
                        "message":"one row exceeds the MCP page budget, project smaller values"
                    });
                    return Ok(out);
                }
                args["first"] = json!(n / 2);
                continue;
            }
            if let Some(analyze) = out["analyze"].as_bool() {
                let mut summary = plan(&page["rows"], analyze);
                if encoded_len(&summary) + encoded_len(&page) > super::MAX_RESULT - 4096 {
                    summary["operators"] = json!([]);
                    summary["operatorsTruncated"] = json!(true);
                }
                out["plan"] = summary;
            }
            out.as_object_mut()
                .unwrap()
                .extend(page.as_object().unwrap().clone());
            return Ok(out);
        }
    }
}
