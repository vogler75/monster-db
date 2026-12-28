//! Bounded, snapshot-pinned editor jobs. Only an opaque ID crosses a node
//! boundary. The owner checks the principal again before returning any page.
use super::{
    App, Error, Identity, J, Result, State, database, int, issue, items, json, pagination, remote,
    str_field,
};
use crate::{
    engine::Token,
    influx, prometheus,
    sql::{query, session::Backend, syntax},
    value::{self, Kind, Output, Value},
};
use parking_lot::Mutex;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

const TTL: i64 = 600_000_000_000;
const LIMIT: usize = 256 << 20;
const MAX_JOBS: usize = 4096;

pub struct Jobs {
    list: Mutex<BTreeMap<String, Job>>,
    pub(super) secret: [u8; 32],
}
impl Default for Jobs {
    fn default() -> Self {
        let mut secret = [0; 32];
        secret[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        secret[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        Self {
            list: Default::default(),
            secret,
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Running,
    Cancelled,
    Failed,
    Succeeded,
    Expired,
}
impl Status {
    fn name(self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Cancelled => "CANCELLED",
            Self::Failed => "FAILED",
            Self::Succeeded => "SUCCEEDED",
            Self::Expired => "EXPIRED",
        }
    }
}
struct Job {
    id: String,
    owner: String,
    node: u64,
    db: String,
    lang: String,
    index: u64,
    token: Token,
    req: String,
    started: i64,
    began: std::time::Instant,
    execution_ms: Option<f64>,
    explain: Option<bool>,
    snapshot_warnings: Vec<&'static str>,
    finished: Option<i64>,
    state: Status,
    error: Option<Error>,
    data: Option<Arc<Output>>,
    bytes: usize,
    cancel: CancellationToken,
}
impl Job {
    fn info(&self) -> J {
        json!({
            "id":self.id,"state":self.state.name(),"databaseId":format!("db-{}",self.db),"language":self.lang,
            "ownerNodeId":self.node.to_string(),"startedAt":value::timestamp(self.started),"finishedAt":self.finished.map(value::timestamp),
            "expiresAt":self.finished.map(|t|value::timestamp(t+TTL)),"requestId":self.req,"readIndex":self.index.to_string(),
            "issue":self.error.as_ref().map(issue),
            "executionMs": self.execution_ms,
            "elapsedMs": self.execution_ms.unwrap_or_else(||self.began.elapsed().as_secs_f64()*1000.0),
            "analyze": self.explain,
            "snapshotWarnings": self.snapshot_warnings,
            "rowsProduced":self.data.as_ref().map_or(0,|r|r.rows.len()).to_string(),"truncated":self.data.as_ref().is_some_and(|r|r.truncated),
        })
    }
    fn visible(&self, id: &Identity) -> bool {
        id.can_read() && (self.owner == id.id || id.admin()) && id.visible(&self.db)
    }
}
impl Jobs {
    pub fn clean(&self, now: i64) {
        self.list.lock().retain(|_, j| {
            let Some(finish) = j.finished else {
                return true;
            };
            if now >= finish + TTL {
                j.state = Status::Expired;
                j.bytes = 0;
                j.data = None;
            }
            now < finish + TTL * 2
        })
    }
    fn finish(&self, job: &str, result: Result<Output>) {
        let mut list = self.list.lock();
        let size = list.values().map(|j| j.bytes).sum::<usize>();
        let Some(j) = list.get_mut(job) else { return };
        if j.state != Status::Running {
            return;
        }
        j.finished = Some(value::now());
        j.execution_ms = Some(j.began.elapsed().as_secs_f64() * 1000.0);
        let res = result.and_then(|out| {
            let bytes =
                out.rows.iter().flatten().map(Value::bytes).sum::<usize>() + out.rows.len() * 24;
            if bytes > query::MAX_RESULT_BYTES || size + bytes > LIMIT {
                return Err(Error::limit(
                    "editor result storage full, retry with a smaller result",
                ));
            }
            j.bytes = bytes;
            j.data = Some(Arc::new(out));
            Ok(())
        });
        if let Err(e) = res {
            j.error = Some(e);
            j.state = Status::Failed
        } else {
            j.state = Status::Succeeded
        }
    }
}
pub(crate) fn parameters(input: &J) -> Result<Vec<(Kind, Value)>> {
    let p = items(input, "parameters")?;
    let mut args = vec![None; p.len()];
    for v in p {
        let i = str_field(v, "name")?
            .trim_start_matches('$')
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0 && *n <= p.len())
            .ok_or_else(|| Error::invalid("parameters must be numbered 1 through N"))?;
        let kind = Kind::from_name(str_field(v, "dataType")?)?;
        let cell = &v["value"];
        let value = if cell.is_null() {
            Value::Null
        } else if let Some(s) = cell.as_str() {
            kind.parse(s)?
        } else if matches!(kind, Kind::I32 | Kind::F32 | Kind::F64 | Kind::Bool) {
            kind.parse(&cell.to_string())?
        } else {
            return Err(Error::invalid(
                "supply this parameter as a string to preserve precision",
            ));
        };
        if args[i - 1].replace((kind, value)).is_some() {
            return Err(Error::invalid("duplicate parameter"));
        }
    }
    Ok(args.into_iter().flatten().collect())
}
async fn run(
    log: &crate::query_log::QueryLog,
    state: Arc<State>,
    id: Identity,
    input: J,
    limit: usize,
    cancel: CancellationToken,
) -> Result<Output> {
    let db = database(&state, &id, str_field(&input, "databaseId")?)?;
    let sql = str_field(&input, "statement")?;
    let lang = str_field(&input, "language")?;
    let params = parameters(&input)?;
    if lang == "SQL" {
        let stmt = syntax::one(sql)?;
        if !stmt.read_only() {
            // The console offers executeStatement on this code.
            super::statements::check(&stmt)?;
            return Err(Error::new(
                "25006",
                "query jobs are read-only, changes need write access",
            ));
        }
        if crate::sql::params::infer(&stmt, db, &[])?.len() != params.len() {
            return Err(Error::new("42P02", "parameter count mismatch"));
        }
        let viewer = crate::query_log::Viewer {
            log,
            user: &id.id,
            admin: id.admin(),
            databases: &id.databases,
        };
        return query::read_as(db, &stmt, &params, limit, false, &id.id, Some(&viewer)).await;
    }
    if !params.is_empty() {
        return Err(Error::unsupported("parameters are supported for SQL only"));
    }
    let when = input["evaluationTime"]
        .as_str()
        .map(value::parse_time)
        .transpose()?
        .unwrap_or_else(value::now);
    if lang == "PROMQL" {
        return prometheus::editor(db, sql, limit, when, &cancel).await;
    }
    influx::flatten(
        influx::execute(
            &state,
            &id,
            input["influxDatabase"].as_str().unwrap_or(&db.name),
            sql,
            &cancel,
        )
        .await?,
        limit,
    )
}
pub async fn start(app: &App, id: &Identity, input: &J) -> Result<J> {
    start_inner(app, id, input, None).await
}

pub(crate) async fn start_mcp(
    app: &App,
    id: &Identity,
    input: &J,
    permits: crate::mcp::Permits,
    began: std::time::Instant,
) -> Result<J> {
    start_inner(app, id, input, Some((permits, began))).await
}

async fn start_inner(
    app: &App,
    id: &Identity,
    input: &J,
    mcp: Option<(crate::mcp::Permits, std::time::Instant)>,
) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    let key = str_field(input, "requestId")?;
    let statement = str_field(input, "statement")?;
    if statement.len() > 256 << 10 || statement.trim().is_empty() {
        return Err(Error::invalid("invalid statement size"));
    }
    let token = Token::new(
        &id.id,
        key,
        &serde_json::to_vec(input).map_err(Error::internal)?,
    )?;
    let s = app.node.read().await?;
    let (permits, began) = match mcp {
        Some((permits, began)) => (Some(permits), began),
        None => (None, std::time::Instant::now()),
    };
    let db = database(&s, id, str_field(input, "databaseId")?)?;
    let limit = int(input, "maxRows", 1000)?;
    let timeout = int(input, "timeoutMs", 10_000)?;
    if limit == 0
        || limit > s.setting(0, "MAX_QUERY_ROWS", 100_000) as usize
        || timeout == 0
        || timeout > s.setting(0, "QUERY_TIMEOUT_MS", 30_000) as usize
    {
        return Err(Error::limit("query limits exceed capabilities"));
    }
    let language = match str_field(input, "language")? {
        "INFLUXQL" => "INFLUXQL",
        "PROMQL" => "PROMQL",
        "SQL" => "SQL",
        _ => {
            return Err(Error::invalid(
                "query language must be SQL, INFLUXQL or PROMQL",
            ));
        }
    };
    let node = app.node.config.node_id;
    let job_id = format!("job-{node}-{}", uuid::Uuid::new_v4().simple());
    let cancel = CancellationToken::new();
    let jobs = app.jobs.clone();
    jobs.clean(value::now());
    let permit;
    let info = {
        let mut list = jobs.list.lock();
        if let Some(old) = list.values().find(|j| j.token.key == token.key) {
            if old.token != token {
                return Err(Error::new("23505", "query request ID already in use"));
            }
            return Ok(old.info());
        }
        if list.len() >= MAX_JOBS {
            return Err(Error::new("53300", "too many retained jobs"));
        }
        permit = app
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::new("53300", "no query slots available"))?;
        let job = Job {
            id: job_id.clone(),
            node,
            db: db.name.clone(),
            owner: id.id.clone(),
            index: s.index,
            token,
            req: key.to_owned(),
            lang: str_field(input, "language")?.into(),
            started: value::now(),
            began,
            execution_ms: None,
            explain: input["analyze"].as_bool(),
            snapshot_warnings: if permits.is_some() {
                crate::mcp::snapshot_warnings(app)
            } else {
                Vec::new()
            },
            finished: None,
            state: Status::Running,
            cancel: cancel.clone(),
            error: None,
            data: None,
            bytes: 0,
        };
        let info = job.info();
        list.insert(job_id.clone(), job);
        info
    };
    let running = app.node.queries.begin(
        crate::query_log::Origin {
            user: id.id.clone(),
            admin: id.admin(),
            database: db.name.clone(),
            language,
            source: if permits.is_some() { "mcp" } else { "api" },
            ..Default::default()
        },
        statement,
        input["parameters"].as_array().map_or(0, Vec::len),
    );
    let log = app.node.queries.clone();
    let id = id.clone();
    let input = input.clone();
    let timer = app.node.monitor.measure();
    tokio::spawn(async move {
        use futures::FutureExt;
        let _mcp_limits = permits;
        let _slot = permit;
        let _timer = timer;
        let task = std::panic::AssertUnwindSafe(run(&log, s, id, input, limit, cancel.clone()))
            .catch_unwind();
        let result = tokio::select! {
            _=cancel.cancelled()=>return,
            result=tokio::time::timeout(Duration::from_millis(timeout as u64),task)=>match result{
                Ok(Ok(out))=>out,Ok(Err(_))=>Err(Error::internal("evaluation failed")),
                Err(_)=>{cancel.cancel();Err(Error::new("57014","query timed out"))}
            },
        };
        running.finish(&result);
        jobs.finish(&job_id, result)
    });
    Ok(info)
}
pub fn local(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    let mut list = app.jobs.list.lock();
    if op == "activeQueries" {
        return Ok(J::Array(
            list.values()
                .filter(|j| j.state == Status::Running && j.visible(id))
                .map(Job::info)
                .collect(),
        ));
    }
    let raw = str_field(args, "id")?;
    let Some(j) = list.get_mut(raw) else {
        return if matches!(op, "queryJob" | "queryChanged") {
            Ok(J::Null)
        } else {
            Err(Error::new(
                "JOB_LOST",
                "query not found or owner restarted, rerun it",
            ))
        };
    };
    if !j.visible(id) {
        return Err(Error::forbidden());
    }
    if op == "cancelQuery" && j.state == Status::Running {
        j.state = Status::Cancelled;
        j.finished = Some(value::now());
        j.execution_ms = Some(j.began.elapsed().as_secs_f64() * 1000.0);
        j.cancel.cancel();
    }
    if op != "queryPage" {
        return Ok(j.info());
    }
    if j.state == Status::Expired {
        return Err(Error::new(
            "JOB_EXPIRED",
            "results expired, rerun the query",
        ));
    }
    let data = j
        .data
        .clone()
        .ok_or_else(|| Error::new("NOT_READY", "job has no successful result"))?;
    let scope = format!("{raw}/{}/{}", j.owner, j.index);
    drop(list);
    let (r, info) = pagination::page(id, &scope, data.rows.len(), args, Some(&app.jobs.secret))?;
    let columns = data
        .fields
        .iter()
        .map(|f| json!({"name":f.name,"nullable":f.nullable,"dataType":f.kind.api()}))
        .collect::<Vec<_>>();
    let rows = data.rows[r]
        .iter()
        .map(|r| {
            r.iter()
                .zip(&data.fields)
                .map(|(v, f)| v.cell(f.kind))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    Ok(json!({"jobId":raw,"columns":columns,"rows":rows,"pageInfo":info}))
}
pub async fn route(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    let n = &app.node;
    if op == "activeQueries" {
        let mut rows = vec![];
        let calls = super::metrics::members(n)
            .into_iter()
            .map(|target| async move {
                if target == n.config.node_id {
                    local(app, id, op, args)
                } else {
                    remote(n, target, id, op, args).await
                }
            });
        for data in futures::future::join_all(calls).await.into_iter().flatten() {
            if let J::Array(jobs) = data {
                rows.extend(jobs)
            }
        }
        rows.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        return pagination::list(id, "activeQueries", args, rows);
    }
    let raw = str_field(args, "id")?;
    let target = raw
        .strip_prefix("job-")
        .and_then(|v| v.split_once('-'))
        .and_then(|(i, _)| i.parse::<u64>().ok())
        .ok_or_else(|| Error::invalid("invalid job ID"))?;
    if target == n.config.node_id {
        return local(app, id, op, args);
    }
    if !super::metrics::members(n).contains(&target) {
        return Err(Error::new(
            "JOB_LOST",
            "owner left the cluster, rerun this query",
        ));
    }
    remote(n, target, id, op, args).await
}
