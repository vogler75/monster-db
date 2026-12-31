//! Background export of one time range to a single Parquet file. The caller
//! chooses the table and range. Directory and file name come from the server.
use super::{App, Error, Identity, J, Result, catalog, issue, json, metrics, remote, str_field};
use crate::{
    engine::Token,
    schema::{Role, Schema},
    sql::{provider::Source, query, session::Backend},
    value::{self, Kind},
};
use datafusion::{arrow::array::RecordBatch, catalog::TableProvider};
use futures::{FutureExt, TryStreamExt};
use parking_lot::Mutex;
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, Encoding, ZstdLevel},
    file::properties::WriterProperties,
};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

const HISTORY: usize = 64;

#[derive(Default)]
pub struct Exports(Mutex<VecDeque<Job>>);

struct Written {
    path: PathBuf,
    bytes: u64,
}
struct Job {
    id: String,
    owner: String,
    token: Token,
    req: String,
    node: u64,
    db: String,
    table: String,
    range: (i64, i64),
    started: i64,
    finished: Option<i64>,
    rows: Arc<AtomicU64>,
    result: Option<Result<Written>>,
    cancel: CancellationToken,
}
impl Job {
    fn info(&self) -> J {
        let written = self.result.as_ref().and_then(|r| r.as_ref().ok());
        let error = self.result.as_ref().and_then(|r| r.as_ref().err());
        let state = match &self.result {
            None => "RUNNING",
            Some(Ok(_)) => "SUCCEEDED",
            Some(Err(_)) if self.cancel.is_cancelled() => "CANCELLED",
            Some(Err(_)) => "FAILED",
        };
        json!({
            "id":self.id,"requestId":self.req,"state":state,"databaseId":format!("db-{}",self.db),
            "tableId":self.table,"ownerNodeId":self.node.to_string(),
            "from":value::timestamp(self.range.0),"to":value::timestamp(self.range.1),
            "startedAt":value::timestamp(self.started),"finishedAt":self.finished.map(value::timestamp),
            "rowsWritten":self.rows.load(Ordering::Relaxed).to_string(),
            "fileName":written.and_then(|w|w.path.file_name()).map(|n|n.to_string_lossy()),
            "path":written.map(|w|w.path.display().to_string()),
            "sizeBytes":written.map(|w|w.bytes.to_string()),
            "issue":error.map(issue),
        })
    }
}

struct Plan {
    source: Arc<dyn TableProvider>,
    time: String,
    then: Vec<String>,
    range: (i64, i64),
    name: String,
}
/// Table names are free text. Keep only characters that are safe in any file name.
fn file_name(db: &str, table: &str, range: (i64, i64)) -> String {
    let safe = |s: &str| {
        s.chars()
            .take(60)
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect::<String>()
    };
    let at = |t| {
        chrono::DateTime::from_timestamp_nanos(t)
            .format("%Y%m%dT%H%M%SZ")
            .to_string()
    };
    format!(
        "{}_{}_{}_{}",
        safe(db),
        safe(table),
        at(range.0),
        at(range.1)
    )
}
fn time_column(schema: &Schema, input: &J) -> Result<usize> {
    let requested = input["timeColumnId"]
        .as_str()
        .map(|id| schema.index_id(id))
        .transpose()?;
    if let Some(time) = schema.time() {
        if requested.is_some_and(|i| i != time) {
            return Err(Error::invalid("a time series exports by its time column"));
        }
        return Ok(time);
    }
    requested
        .filter(|&i| schema.columns[i].kind == Kind::Time)
        .ok_or_else(|| Error::invalid("choose a timestamp column for this table"))
}
async fn write(
    dir: &Path,
    plan: Plan,
    rows: &AtomicU64,
    cancel: &CancellationToken,
) -> Result<Written> {
    std::fs::create_dir_all(dir).map_err(|e| {
        Error::new(
            "58030",
            format!("cannot create export directory {}: {e}", dir.display()),
        )
    })?;
    // Holds the unfinished file and sort spills. Dropped on every outcome.
    let scratch = tempfile::Builder::new()
        .prefix(".mdb-export-")
        .tempdir_in(dir)
        .map_err(|e| {
            Error::new(
                "58030",
                format!("cannot write to export directory {}: {e}", dir.display()),
            )
        })?;
    let schema = plan.source.schema();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_row_count(Some(256 << 10))
        .set_max_row_group_bytes(Some(64 << 20))
        .set_column_dictionary_enabled(plan.time.as_str().into(), false)
        .set_column_encoding(plan.time.as_str().into(), Encoding::DELTA_BINARY_PACKED)
        .build();
    let mut file = tempfile::NamedTempFile::new_in(scratch.path()).map_err(Error::internal)?;
    let mut writer = ArrowWriter::try_new(file.as_file_mut(), schema.clone(), Some(props))
        .map_err(Error::internal)?;
    let then = plan.then.iter().map(String::as_str).collect::<Vec<_>>();
    let mut stream =
        query::time_range(plan.source, &plan.time, &then, plan.range, scratch.path()).await?;
    let failed = |e: parquet::errors::ParquetError| {
        Error::new("58030", format!("writing the export failed: {e}"))
    };
    loop {
        let batch = tokio::select! {
            _ = cancel.cancelled() => return Err(Error::new("57014", "export cancelled")),
            batch = stream.try_next() => batch.map_err(query::df_error)?,
        };
        let Some(batch) = batch else { break };
        let count = batch.num_rows() as u64;
        let batch = RecordBatch::try_new(schema.clone(), batch.columns().to_vec())
            .map_err(Error::internal)?;
        tokio::task::block_in_place(|| writer.write(&batch)).map_err(failed)?;
        rows.fetch_add(count, Ordering::Relaxed);
    }
    tokio::task::block_in_place(|| writer.close()).map_err(failed)?;
    if rows.load(Ordering::Relaxed) == 0 {
        return Err(Error::new("NO_DATA", "no rows in this time range"));
    }
    let synced = tokio::task::block_in_place(|| {
        file.as_file().sync_all()?;
        file.as_file().metadata()
    });
    let bytes = synced.map_err(Error::internal)?.len();
    // Never replace an earlier export of the same range.
    for i in 1..1000 {
        let suffix = if i == 1 {
            String::new()
        } else {
            format!("-{i}")
        };
        let path = dir.join(format!("{}{suffix}.parquet", plan.name));
        match file.persist_noclobber(&path) {
            Ok(_) => return Ok(Written { path, bytes }),
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => file = e.file,
            Err(e) => {
                return Err(Error::new(
                    "58030",
                    format!("saving the export failed: {e}"),
                ));
            }
        }
    }
    Err(Error::limit("too many exports of this range"))
}

pub(super) async fn start(app: &App, id: &Identity, input: &J) -> Result<J> {
    if !id.admin() {
        return Err(Error::forbidden());
    }
    let req = str_field(input, "requestId")?;
    let body = serde_json::to_vec(input).map_err(Error::internal)?;
    let token = Token::new(&id.id, req, &body)?;
    let range = (
        value::parse_time(str_field(input, "from")?)?,
        value::parse_time(str_field(input, "to")?)?,
    );
    if range.0 >= range.1 {
        return Err(Error::invalid("the end must be after the start"));
    }
    // Report a usable location even if the server was started with a relative path.
    let dir = std::path::absolute(app.node.config.exports()).map_err(Error::internal)?;
    let state = app.node.read().await?;
    let raw = str_field(input, "tableId")?;
    let (db, schema, source): (_, _, Arc<dyn TableProvider>) =
        match catalog::find_external(&state, id, raw) {
            Some((db, t)) => (db, &t.schema, t.source(&db.files)),
            None => {
                let (db, table) = catalog::find_table(&state, id, raw)?;
                let source: Arc<dyn TableProvider> =
                    match crate::archive::mounted(db).filter(|a| a.catalog.schema.id == raw) {
                        Some(a) => a.clone(),
                        None => Arc::new(Source::new(table)),
                    };
                (db, &table.schema, source)
            }
        };
    let time = time_column(schema, input)?;
    let name = |i: usize| schema.columns[i].name.clone();
    let plan = Plan {
        source,
        time: name(time),
        then: if schema.series {
            schema.indices(Role::Tag).map(name).collect()
        } else {
            schema.primary.iter().copied().map(name).collect()
        },
        range,
        name: file_name(&db.name, &schema.name, range),
    };
    let node = app.node.config.node_id;
    let job = Job {
        id: format!("export-{node}-{}", uuid::Uuid::new_v4().simple()),
        owner: id.id.clone(),
        token,
        req: req.to_owned(),
        node,
        db: db.name.clone(),
        table: schema.id.clone(),
        range,
        started: value::now(),
        finished: None,
        rows: Default::default(),
        result: None,
        cancel: CancellationToken::new(),
    };
    let (job_id, rows, cancel) = (job.id.clone(), job.rows.clone(), job.cancel.clone());
    let info = job.info();
    {
        let mut list = app.exports.0.lock();
        if let Some(old) = list.iter().find(|j| j.token.key == job.token.key) {
            if old.token != job.token {
                return Err(Error::new("23505", "export request ID already in use"));
            }
            return Ok(old.info());
        }
        if list.iter().any(|j| j.result.is_none()) {
            return Err(Error::new(
                "53300",
                "another export is running on this node",
            ));
        }
        list.truncate(HISTORY - 1);
        list.push_front(job);
    }
    tracing::info!(actor=%id.id, table=%schema.id, export=%job_id, "starting export");
    let exports = app.exports.clone();
    tokio::spawn(async move {
        let task = std::panic::AssertUnwindSafe(write(&dir, plan, &rows, &cancel)).catch_unwind();
        let result = task
            .await
            .unwrap_or_else(|_| Err(Error::internal("export failed")));
        match &result {
            Ok(w) => tracing::info!(export=%job_id, bytes=w.bytes, "export finished"),
            Err(e) => tracing::warn!(export=%job_id, code=%e.code, "export stopped: {e}"),
        }
        let mut list = exports.0.lock();
        if let Some(job) = list.iter_mut().find(|j| j.id == job_id) {
            job.finished = Some(value::now());
            job.result = Some(result);
        }
    });
    Ok(info)
}
pub(super) fn local(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    if !id.admin() {
        return Err(Error::forbidden());
    }
    let raw = str_field(args, "id")?;
    let list = app.exports.0.lock();
    let Some(job) = list.iter().find(|j| j.id == raw) else {
        return if op == "exportJob" {
            Ok(J::Null)
        } else {
            Err(Error::new("JOB_LOST", "export not found on its node"))
        };
    };
    if !id.visible(&job.db) || job.owner != id.id && !id.cluster_admin() {
        return Err(Error::forbidden());
    }
    if op == "cancelExport" && job.result.is_none() {
        job.cancel.cancel();
    }
    Ok(job.info())
}
pub(super) async fn route(app: &App, id: &Identity, op: &str, args: &J) -> Result<J> {
    if !id.admin() {
        return Err(Error::forbidden());
    }
    let node = &app.node;
    let target = str_field(args, "id")?
        .strip_prefix("export-")
        .and_then(|v| v.split_once('-'))
        .and_then(|(n, _)| n.parse::<u64>().ok())
        .ok_or_else(|| Error::invalid("invalid export ID"))?;
    if target == node.config.node_id {
        return local(app, id, op, args);
    }
    if !metrics::members(node).contains(&target) {
        return Err(Error::new("JOB_LOST", "the export's node left the cluster"));
    }
    remote(node, target, id, op, args).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::State;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    fn plan(state: &State, range: (i64, i64)) -> Result<Plan> {
        let table = state.table("lab", "s")?;
        Ok(Plan {
            source: Arc::new(Source::new(table)),
            time: "time".into(),
            then: vec!["m".into()],
            range,
            name: file_name("lab", "../s?", range),
        })
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn one_sorted_file_with_an_exclusive_end() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("exports");
        let mut state = State::initial("lab");
        let lines = "s,m=b v=1 10\ns,m=a v=2 10\ns,m=a v=3 9\ns,m=a v=4 20\ns,m=a v=5 8";
        let cmd = crate::ingest::prepare(&state, "lab", lines, "s", 0)?;
        state.apply(&cmd, 1)?;
        let (mut state, _) = state.checkpoint(dir.path(), false)?;
        // Replace a stored value with a pending one.
        let cmd = crate::ingest::prepare(&state, "lab", "s,m=a v=33 9", "s", 0)?;
        state.apply(&cmd, 2)?;
        let range = (9_000_000_000, 20_000_000_000);
        let cancel = CancellationToken::new();
        for expected in [
            "lab____s__19700101T000009Z_19700101T000020Z.parquet",
            "lab____s__19700101T000009Z_19700101T000020Z-2.parquet",
        ] {
            let rows = AtomicU64::new(0);
            let done = write(&out, plan(&state, range)?, &rows, &cancel).await?;
            assert_eq!(done.path, out.join(expected));
            assert_eq!(rows.into_inner(), 3);
            let file = std::fs::File::open(&done.path).unwrap();
            assert_eq!(file.metadata().unwrap().len(), done.bytes);
            let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
            let schema = Source::new(state.table("lab", "s")?).schema();
            assert_eq!(reader.schema().fields(), schema.fields());
            let kinds = schema
                .fields()
                .iter()
                .map(|f| Kind::from_field(f))
                .collect::<Vec<_>>();
            let v = schema.index_of("v").unwrap();
            let values = reader
                .build()
                .unwrap()
                .flat_map(|b| crate::columnar::rows(&b.unwrap(), &kinds).unwrap())
                .map(|r| r[v].number().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(values, [33., 2., 1.]);
        }
        let rows = AtomicU64::new(0);
        let empty = write(&out, plan(&state, (0, 1))?, &rows, &cancel).await;
        assert_eq!(empty.err().unwrap().code, "NO_DATA");
        cancel.cancel();
        let stopped = write(&out, plan(&state, range)?, &AtomicU64::new(0), &cancel).await;
        assert_eq!(stopped.err().unwrap().code, "57014");
        assert_eq!(std::fs::read_dir(&out).unwrap().count(), 2);
        Ok(())
    }
}
