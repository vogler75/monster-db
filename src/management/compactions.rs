//! Manual compaction of one table on one node. A preview names the files, a
//! background job of the same node works on them. Any node can observe the job.
use super::{
    App, Error, Identity, J, Result, catalog, files, issue, json, metrics, remote, str_field,
};
use crate::{
    compact::{self, Mode, Order, Plan, Progress},
    engine::Token,
    schema::DAY,
    sql::session::Backend,
    value,
};
use futures::FutureExt;
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    sync::{Arc, atomic::Ordering},
};

const HISTORY: usize = 64;
const PLANS: usize = 32;
const PLAN_TTL: i64 = 600_000_000_000;

#[derive(Default)]
pub struct Compactions(Mutex<Lists>);
#[derive(Default)]
struct Lists {
    plans: VecDeque<Preview>,
    jobs: VecDeque<Job>,
}
/// What a plan and its job are about.
#[derive(Clone)]
struct Target {
    owner: String,
    db: String,
    table: String,
    name: String,
    revision: u64,
    installed: u64,
    mode: Mode,
    within: Option<String>,
}
struct Preview {
    id: String,
    expires: i64,
    target: Target,
    plan: Plan,
}
struct Job {
    id: String,
    token: Token,
    req: String,
    node: u64,
    target: Target,
    groups: usize,
    files: usize,
    bytes: u64,
    started: i64,
    finished: Option<i64>,
    progress: Arc<Progress>,
    result: Option<Result<()>>,
}
impl Job {
    fn info(&self, app: &App) -> J {
        let error = self.result.as_ref().and_then(|r| r.as_ref().err());
        let state = match &self.result {
            None => "RUNNING",
            Some(Ok(_)) => "SUCCEEDED",
            Some(Err(e)) if e.code == "57014" => "CANCELLED",
            Some(Err(_)) => "FAILED",
        };
        let p = &self.progress;
        let done = p.result.lock().clone();
        let phase = if self.result.is_some() {
            J::Null
        } else if p.cancelled.load(Ordering::Acquire) {
            json!("STOPPING")
        } else if p.publishing.load(Ordering::Acquire) {
            json!("PUBLISHING")
        } else {
            json!("WRITING")
        };
        let waiting = if done.replaced.is_empty() {
            0
        } else {
            app.node.store.awaiting(&done.replaced)
        };
        json!({
            "id":self.id,"requestId":self.req,"state":state,"phase":phase,
            "databaseId":format!("db-{}",self.target.db),"tableId":self.target.table,
            "tableName":self.target.name,"ownerNodeId":self.node.to_string(),
            "mode":self.target.mode.name(),"within":self.target.within,
            "startedAt":value::timestamp(self.started),"finishedAt":self.finished.map(value::timestamp),
            "totalGroups":self.groups,"processedGroups":p.groups.load(Ordering::Acquire),
            "totalFiles":self.files.to_string(),
            "totalBytes":self.bytes.to_string(),
            "processedBytes":p.bytes.load(Ordering::Acquire).min(self.bytes).to_string(),
            "publishedGroups":done.groups,"filesBefore":done.files_before.to_string(),
            "filesAfter":done.files_after.to_string(),"bytesBefore":done.bytes_before.to_string(),
            "bytesAfter":done.bytes_after.to_string(),"changedGroups":done.changed,
            "oversizedGroups":done.oversized,"filesAwaitingRemoval":waiting.to_string(),
            "issue":error.map(issue),
        })
    }
}

/// What this node merges on its own in one time series.
pub(super) async fn automatic(app: &App, id: &Identity, args: &J) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    let slices = &app.node.store.slices;
    let raw = str_field(args, "tableId")?;
    // Look at the work before the state. A file in between shows in both.
    let running = slices.running.lock().as_ref().and_then(|r| {
        let rows = r.rows.load(Ordering::Relaxed).min(r.total);
        (r.table == raw).then(|| {
            json!({
                "period":r.period,"startedAt":value::timestamp(r.started),
                "processedRows":rows.to_string(),"totalRows":r.total.to_string(),
                "filesBefore":r.files.to_string(),
            })
        })
    });
    let last = slices.merged.lock().get(raw).map(|m| {
        json!({
            "period":m.period,"finishedAt":value::timestamp(m.finished),
            "filesBefore":m.files.0.to_string(),"filesAfter":m.files.1.to_string(),
            "rowCount":m.rows.to_string(),
        })
    });
    let state = app.node.read().await?;
    let (_, table) = catalog::find_table(&state, id, raw)?;
    if !table.schema.series {
        return Ok(J::Null);
    }
    let (waiting, due, next) = slices.outlook(table);
    let day = |day: i64| value::timestamp(day.saturating_mul(DAY))[..10].to_owned();
    Ok(json!({
        "nodeId":app.node.config.node_id.to_string(),"running":running,
        "waitingForCheckpoint":waiting,"dueDays":due,
        "nextPeriod":next.map(|n|day(n.0)),"nextAt":next.map(|n|value::timestamp(n.1)),
        "last":last,
    }))
}

pub(super) async fn preview(app: &App, id: &Identity, args: &J) -> Result<J> {
    if !id.cluster_admin() {
        return Err(Error::forbidden());
    }
    let mode = Mode::parse(str_field(args, "mode")?)?;
    let within = args["within"].as_str().map(str::to_owned);
    let days = within.as_deref().map(files::days).transpose()?;
    let raw = str_field(args, "tableId")?.to_owned();
    // Read the counter first. An installation in between makes the plan stale.
    let installed = app.node.store.installed.load(Ordering::Acquire);
    let state = app.node.read().await?;
    let index = state.index;
    let user = id.clone();
    let mut size = compact::Target::default();
    if mode != Mode::Bulk && !(args["maxFileBytes"].is_null() && args["filePeriod"].is_null()) {
        return Err(Error::invalid(
            "only merged uploads have a file size and a file period",
        ));
    }
    if let Some(bytes) = args["maxFileBytes"].as_str() {
        let bytes = bytes.parse().ok();
        let range = compact::Target::MIN..=compact::Target::MAX;
        size.bytes = bytes
            .filter(|b| range.contains(b))
            .ok_or_else(|| Error::invalid("maxFileBytes must be between 16777216 and 536870912"))?;
    }
    let period = args["filePeriod"].as_str().map(compact::Period::parse);
    size.period = period.transpose()?;
    let (target, plan) = tokio::task::spawn_blocking(move || {
        let (db, table) = catalog::find_table(&state, &user, &raw)?;
        if crate::archive::mounted(db).is_some_and(|a| a.catalog.schema.id == raw) {
            return Err(Error::invalid(
                "the files of an archive belong to its operator",
            ));
        }
        let plan = compact::plan(&state, table, mode, size, days.as_ref())?;
        let target = Target {
            owner: user.id,
            db: db.name.clone(),
            table: raw,
            name: table.schema.name.clone(),
            revision: table.schema.revision,
            installed,
            mode,
            within,
        };
        Ok((target, plan))
    })
    .await
    .map_err(Error::internal)??;
    let node = app.node.config.node_id;
    let preview = Preview {
        id: format!("plan-{node}-{}", uuid::Uuid::new_v4().simple()),
        expires: value::now() + PLAN_TTL,
        target,
        plan,
    };
    let plan = &preview.plan;
    let info = json!({
        "id":preview.id,"mode":mode.name(),"tableId":preview.target.table,
        "within":preview.target.within,"nodeId":node.to_string(),"readIndex":index.to_string(),
        "expiresAt":value::timestamp(preview.expires),"groups":plan.groups.len(),
        "filesBefore":plan.files().to_string(),"filesAfter":plan.after().to_string(),
        "inputBytes":plan.bytes().to_string(),"temporaryBytes":plan.space().to_string(),
        "remainingGroups":plan.left.0,"remainingFiles":plan.left.1.to_string(),
        "skipped":plan.skipped.iter()
            .map(|(reason,files)|json!({"reason":reason,"files":files.to_string()}))
            .collect::<Vec<_>>(),
    });
    let mut lists = app.compactions.0.lock();
    lists.plans.truncate(PLANS - 1);
    lists.plans.push_front(preview);
    Ok(info)
}

fn start(app: &App, id: &Identity, args: &J) -> Result<J> {
    let plan_id = str_field(args, "planId")?;
    let req = str_field(args, "requestId")?;
    let token = Token::new(&id.id, req, plan_id.as_bytes())?;
    let node = app.node.clone();
    let mut lists = app.compactions.0.lock();
    if let Some(old) = lists.jobs.iter().find(|j| j.token.key == token.key) {
        if old.token != token {
            return Err(Error::new("23505", "compaction request ID already in use"));
        }
        return Ok(old.info(app));
    }
    let stale = || Error::new("40001", "the preview is no longer valid, preview again");
    let now = value::now();
    let at = lists
        .plans
        .iter()
        .position(|p| p.id == plan_id && p.target.owner == id.id && p.expires > now)
        .ok_or_else(stale)?;
    let target = lists.plans[at].target.clone();
    let state = node.store.state.load_full();
    let current = state.table(&target.db, &target.name).map_err(|_| stale())?;
    if current.schema.id != target.table
        || current.schema.revision != target.revision
        || node.store.installed.load(Ordering::Acquire) != target.installed
    {
        return Err(stale());
    }
    if lists.plans[at].plan.groups.is_empty() {
        return Err(Error::new(
            "NO_DATA",
            "this preview has no files to combine",
        ));
    }
    if lists.jobs.iter().any(|j| j.result.is_none()) {
        return Err(Error::new(
            "53300",
            "another compaction is running on this node",
        ));
    }
    let plan = lists.plans.remove(at).expect("found above").plan;
    let job = Job {
        id: format!(
            "compaction-{}-{}",
            node.config.node_id,
            uuid::Uuid::new_v4().simple()
        ),
        token,
        req: req.to_owned(),
        node: node.config.node_id,
        groups: plan.groups.len(),
        files: plan.files(),
        bytes: plan.bytes(),
        started: now,
        finished: None,
        progress: Default::default(),
        result: None,
        target,
    };
    let order = Order {
        database: job.target.db.clone(),
        table: job.target.name.clone(),
        id: job.target.table.clone(),
        installed: job.target.installed,
        groups: plan.groups,
    };
    let (job_id, progress) = (job.id.clone(), job.progress.clone());
    tracing::info!(actor=%id.id, table=%job.target.table, mode=job.target.mode.name(),
        files=job.files, compaction=%job_id, "starting compaction");
    let info = job.info(app);
    lists.jobs.truncate(HISTORY - 1);
    lists.jobs.push_front(job);
    drop(lists);
    let compactions = app.compactions.clone();
    tokio::spawn(async move {
        let task = std::panic::AssertUnwindSafe(compact::run(node, order, progress.clone()));
        let result = task
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(Error::internal("compaction failed")));
        let done = progress.result.lock().clone();
        match &result {
            Ok(()) => tracing::info!(compaction=%job_id, before=done.files_before,
                after=done.files_after, changed=done.changed, "compaction finished"),
            Err(e) => tracing::warn!(compaction=%job_id, code=%e.code, before=done.files_before,
                after=done.files_after, "compaction stopped: {e}"),
        }
        let mut lists = compactions.0.lock();
        if let Some(job) = lists.jobs.iter_mut().find(|j| j.id == job_id) {
            job.finished = Some(value::now());
            job.result = Some(result);
        }
    });
    Ok(info)
}
pub(super) fn local(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    if !id.cluster_admin() {
        return Err(Error::forbidden());
    }
    if op == "startCompaction" {
        return start(app, id, args);
    }
    let lists = app.compactions.0.lock();
    if op == "compactionJobs" {
        let table = args["tableId"].as_str();
        let jobs = lists.jobs.iter();
        let jobs = jobs.filter(|j| table.is_none_or(|t| j.target.table == t));
        return Ok(jobs.map(|j| j.info(app)).collect());
    }
    let raw = str_field(args, "id")?;
    let Some(job) = lists.jobs.iter().find(|j| j.id == raw) else {
        return if op == "compactionJob" {
            Ok(J::Null)
        } else {
            Err(Error::new("JOB_LOST", "compaction not found on its node"))
        };
    };
    if op == "cancelCompaction" && job.result.is_none() {
        job.progress.cancelled.store(true, Ordering::Release);
    }
    Ok(job.info(app))
}
pub(super) async fn route(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    if !id.cluster_admin() {
        return Err(Error::forbidden());
    }
    let node = &app.node;
    if op == "compactionJobs" {
        let calls = metrics::members(node).into_iter().map(|target| async move {
            if target == node.config.node_id {
                local(app, id, op, args)
            } else {
                remote(node, target, id, op, args).await
            }
        });
        // The jobs of an unreachable node are missing until it returns.
        let mut jobs = vec![];
        for found in futures::future::join_all(calls).await.into_iter().flatten() {
            if let J::Array(list) = found {
                jobs.extend(list);
            }
        }
        jobs.sort_by(|a, b| b["startedAt"].as_str().cmp(&a["startedAt"].as_str()));
        jobs.truncate(HISTORY);
        return Ok(J::Array(jobs));
    }
    let (key, prefix) = match op {
        "startCompaction" => ("planId", "plan-"),
        _ => ("id", "compaction-"),
    };
    let target = str_field(args, key)?
        .strip_prefix(prefix)
        .and_then(|v| v.split_once('-'))
        .and_then(|(n, _)| n.parse::<u64>().ok())
        .ok_or_else(|| Error::invalid("invalid compaction ID"))?;
    if target == node.config.node_id {
        return local(app, id, op, args);
    }
    if !metrics::members(node).contains(&target) {
        return Err(Error::new("JOB_LOST", "the node of this compaction left"));
    }
    remote(node, target, id, op, args).await
}
