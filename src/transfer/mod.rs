//! Table export and import over the admin listener. The server streams Parquet
//! and commits uploaded rows through the ordinary write path. It never opens a
//! path named by a client. See [`client`] for the commands that use this.
pub mod client;

use crate::{
    active, auth, columnar,
    engine::{Change, Command, Database, MAX_COMMAND, MAX_MUTATIONS, State, Token},
    error::{Error, Result},
    ingest::{self, Points},
    schema::{Role, Schema},
    server::App,
    sql::{
        ddl,
        provider::Source,
        query::{df_error, empty_context},
        session::Backend,
    },
    table::Table,
    value::{self, Kind, Row, Value},
};
use axum::{
    Extension, Json,
    body::Body,
    extract::{DefaultBodyLimit, Query, State as AxumState},
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use bytes::Bytes;
use datafusion::{
    arrow::{
        array::RecordBatch,
        datatypes::{DataType, SchemaRef},
    },
    catalog::TableProvider,
    common::{Column, ScalarValue},
    prelude::{Expr, lit},
};
use futures::TryStreamExt;
use parking_lot::Mutex;
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, ZstdLevel},
    file::{metadata::KeyValue, properties::WriterProperties},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as J, json};
use std::{collections::BTreeSet, io, sync::Arc, time::Duration};

/// Parquet file metadata with the table definition of an export.
pub const DEFINITION: &str = "monsterdb.table";
pub const PARQUET: &str = "application/vnd.apache.parquet";
pub const MAX_UPLOAD: usize = 16 << 20;

/// What an import does with a row whose key is already stored.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Existing {
    /// Stop with an error. Batches committed before stay.
    #[default]
    Fail,
    /// Keep the stored row.
    Skip,
    /// Overwrite the stored row. A time series keeps fields missing in the file.
    Replace,
}

/// The table as created by an import. Identity and revision are new there.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Definition {
    pub format: u32,
    pub table: Schema,
}
impl Definition {
    const FORMAT: u32 = 1;
    fn new(schema: &Schema) -> Self {
        Self {
            format: Self::FORMAT,
            table: schema.clone(),
        }
    }
    fn schema(self, name: &str) -> Result<Schema> {
        if self.format != Self::FORMAT {
            return Err(Error::unsupported(
                "the file was exported by a newer version, create the table first",
            ));
        }
        let t = self.table;
        if t.id.starts_with("ext-") && t.primary.is_empty() {
            return Err(Error::unsupported(
                "external tables have no primary key, create the destination table with a key before importing",
            ));
        }
        if t.columns
            .iter()
            .any(|c| matches!(c.kind, Kind::Decimal(p, s) if p == 0 || p > 38 || s > p))
        {
            return Err(Error::invalid("invalid DECIMAL precision or scale"));
        }
        Schema::new(name, t.series, t.columns, t.primary)
    }
}

#[derive(Deserialize)]
struct Listing {
    db: String,
}
#[derive(Deserialize)]
struct Export {
    db: String,
    table: String,
    from: Option<String>,
    to: Option<String>,
    /// Column for the time range. Only needed for relational tables.
    time: Option<String>,
}
#[derive(Deserialize)]
struct Target {
    db: String,
    table: String,
    #[serde(default)]
    existing: Existing,
}
type Remote = Option<Extension<auth::Identity>>;

pub fn routes() -> axum::Router<App> {
    axum::Router::new()
        .route("/tables/list", get(list))
        .route("/tables/export", get(export))
        .route(
            "/tables/create",
            post(create).layer(DefaultBodyLimit::max(4 << 20)),
        )
        .route(
            "/tables/import",
            post(import).layer(DefaultBodyLimit::max(MAX_UPLOAD)),
        )
}

/// The listener sets the identity of a remote peer, which must never inherit
/// the local administrator.
async fn admin(app: &App, remote: Remote, headers: &HeaderMap, db: &str) -> Result<auth::Identity> {
    let id = match remote {
        Some(Extension(id)) => id,
        None => auth::authenticate(&app.node.config, headers).await?,
    };
    if !id.admin() {
        return Err(Error::forbidden());
    }
    id.check(db)?;
    Ok(id)
}

async fn list(
    AxumState(app): AxumState<App>,
    remote: Remote,
    headers: HeaderMap,
    Query(q): Query<Listing>,
) -> Result<Json<J>> {
    admin(&app, remote, &headers, &q.db).await?;
    let state = app.node.read().await?;
    let db = state.database(&q.db)?;
    let tables = db
        .tables
        .values()
        .chain(crate::archive::mounted(db).map(|a| &a.catalog))
        .map(|t| t.schema.name.as_str())
        .chain(db.external.keys().map(String::as_str))
        .collect::<BTreeSet<_>>();
    Ok(Json(json!({ "tables": tables })))
}

struct Plan {
    source: Arc<dyn TableProvider>,
    range: Option<(String, Option<i64>, Option<i64>)>,
    definition: String,
}
fn plan(state: &State, q: &Export) -> Result<Plan> {
    let db = state.database(&q.db)?;
    let archived = crate::archive::mounted(db).filter(|a| a.catalog.schema.name == q.table);
    let (source, schema): (Arc<dyn TableProvider>, _) = match archived {
        Some(a) => (a.clone(), &a.catalog.schema),
        None if db.external.contains_key(&q.table) => {
            let t = &db.external[&q.table];
            (t.source(&db.files), &t.schema)
        }
        None => {
            let table = db.table(&q.table)?;
            (Arc::new(Source::new(table)), &table.schema)
        }
    };
    let at = |s: &Option<String>| s.as_deref().map(value::parse_time).transpose();
    let (from, to) = (at(&q.from)?, at(&q.to)?);
    if from.zip(to).is_some_and(|(a, b)| a >= b) {
        return Err(Error::invalid("the end must be after the start"));
    }
    let column = match (&q.time, schema.time()) {
        (Some(name), time) => {
            let i = schema.idx(name)?;
            if schema.columns[i].kind != Kind::Time || time.is_some_and(|t| t != i) {
                return Err(Error::invalid(format!(
                    "{name} is not the time column of this table"
                )));
            }
            Some(i)
        }
        (None, time) => time,
    };
    let range = if from.is_some() || to.is_some() {
        let i = column.ok_or_else(|| {
            Error::invalid("name a timestamp column to export a time range of this table")
        })?;
        Some((schema.columns[i].name.clone(), from, to))
    } else {
        None
    };
    Ok(Plan {
        source,
        range,
        definition: serde_json::to_string(&Definition::new(schema)).map_err(Error::internal)?,
    })
}

/// Collects what the Parquet writer finished, for the next part of the response.
#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);
impl io::Write for Buffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.lock().extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
type Parts = tokio::sync::mpsc::Sender<io::Result<Bytes>>;

/// Rows arrive in storage order. Sorting would need disk space for the table.
async fn write(plan: Plan, parts: &Parts) -> Result<u64> {
    let schema: SchemaRef = plan.source.schema();
    let mut df = empty_context()?.read_table(plan.source).map_err(df_error)?;
    if let Some((name, from, to)) = plan.range {
        // Names are exact catalog identifiers, so never parse or fold them.
        let time = Expr::Column(Column::from_name(name));
        let at = |t| {
            lit(ScalarValue::TimestampNanosecond(
                Some(t),
                Some("UTC".into()),
            ))
        };
        if let Some(t) = from {
            df = df.filter(time.clone().gt_eq(at(t))).map_err(df_error)?;
        }
        if let Some(t) = to {
            df = df.filter(time.lt(at(t))).map_err(df_error)?;
        }
    }
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_row_count(Some(256 << 10))
        .set_max_row_group_bytes(Some(64 << 20))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            DEFINITION.to_owned(),
            plan.definition,
        )]))
        .build();
    let buffer = Buffer::default();
    let mut writer = ArrowWriter::try_new(buffer.clone(), schema.clone(), Some(props))
        .map_err(Error::internal)?;
    let mut stream = df.execute_stream().await.map_err(df_error)?;
    let gone = || Error::new("57014", "the client closed the connection");
    let mut rows = 0;
    loop {
        let batch = tokio::select! {
            _ = parts.closed() => return Err(gone()),
            batch = stream.try_next() => batch.map_err(df_error)?,
        };
        let Some(batch) = batch else { break };
        rows += batch.num_rows() as u64;
        let batch = RecordBatch::try_new(schema.clone(), batch.columns().to_vec())
            .map_err(Error::internal)?;
        tokio::task::block_in_place(|| writer.write(&batch)).map_err(Error::internal)?;
        let ready = std::mem::take(&mut *buffer.0.lock());
        if !ready.is_empty() {
            parts.send(Ok(ready.into())).await.map_err(|_| gone())?;
        }
    }
    tokio::task::block_in_place(|| writer.close()).map_err(Error::internal)?;
    let ready = std::mem::take(&mut *buffer.0.lock());
    parts.send(Ok(ready.into())).await.map_err(|_| gone())?;
    Ok(rows)
}

async fn export(
    AxumState(app): AxumState<App>,
    remote: Remote,
    headers: HeaderMap,
    Query(q): Query<Export>,
) -> Result<Response> {
    let id = admin(&app, remote, &headers, &q.db).await?;
    let permit = app
        .transfers
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::new("53300", "too many table exports are running"))?;
    // One pinned state is a consistent copy and keeps its files alive.
    let state = app.node.read().await?;
    let plan = plan(&state, &q)?;
    tracing::info!(actor=%id.id, database=%q.db, table=%q.table, "starting table export");
    let (parts, receiver) = tokio::sync::mpsc::channel(4);
    tokio::spawn(async move {
        let _permit = permit;
        let _state = state;
        match write(plan, &parts).await {
            Ok(rows) => tracing::info!(table=%q.table, rows, "table export finished"),
            Err(e) => {
                tracing::warn!(table=%q.table, code=%e.code, "table export stopped: {e}");
                // Break the response, so that the client never keeps a partial file.
                let _ = parts.send(Err(io::Error::other(e))).await;
            }
        }
    });
    let stream = futures::stream::unfold(receiver, |mut r| async move {
        r.recv().await.map(|part| (part, r))
    });
    Ok(([(header::CONTENT_TYPE, PARQUET)], Body::from_stream(stream)).into_response())
}

async fn create(
    AxumState(app): AxumState<App>,
    remote: Remote,
    headers: HeaderMap,
    Query(q): Query<Target>,
    Json(definition): Json<Definition>,
) -> Result<Json<J>> {
    let id = admin(&app, remote, &headers, &q.db).await?;
    app.node.allow_write().map_err(Error::public_write_gate)?;
    let state = app.node.read().await?;
    let db = state.database(&q.db)?;
    if db.external.contains_key(&q.table) {
        return Err(Error::new(
            "25006",
            format!("external table {} is read-only", q.table),
        ));
    }
    let command = ddl::create(&state, &q.db, definition.schema(&q.table)?)?;
    drop(state);
    let applied = app
        .node
        .commit(command)
        .await
        .map_err(Error::public_write_gate)?;
    tracing::info!(actor=%id.id, database=%q.db, table=%q.table, "table created by an import");
    Ok(Json(json!({ "index": applied.index })))
}

/// Rows as assignments to columns of the table, matched by name.
fn decode(schema: &Schema, data: Bytes) -> Result<Vec<Vec<(usize, Value)>>> {
    let bad = |e: &dyn std::fmt::Display| Error::invalid(format!("invalid Parquet data: {e}"));
    let builder = ParquetRecordBatchReaderBuilder::try_new(data).map_err(|e| bad(&e))?;
    let meta = builder.metadata();
    let size = meta
        .row_groups()
        .iter()
        .map(|g| g.total_byte_size().max(0) as u64)
        .fold(0, u64::saturating_add);
    if meta.file_metadata().num_rows() > MAX_MUTATIONS as i64 || size > 128 << 20 {
        return Err(Error::limit("too many rows in one import batch"));
    }
    // Generated columns are recomputed from their document.
    let mut columns = vec![];
    for (position, field) in builder.schema().fields().iter().enumerate() {
        let i = schema.idx(field.name()).map_err(|_| {
            Error::column(field.name()).context("the file has a column the table lacks")
        })?;
        if columns.iter().any(|&(_, seen, _)| seen == i) {
            return Err(Error::invalid(format!(
                "column {} occurs twice in the file",
                field.name()
            )));
        }
        let source = Kind::from_field(field);
        let text = match field.data_type() {
            DataType::Dictionary(_, v) => v.as_ref(),
            d => d,
        };
        let unknown = source.arrow() == DataType::Utf8
            && !matches!(
                text,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
            );
        // Lists and bytes have no text form that another column should store.
        let special = source == Kind::Bytes || source.array();
        if unknown || special && schema.columns[i].kind != source {
            return Err(Error::unsupported(format!(
                "column {} has the unsupported Parquet type {}",
                field.name(),
                field.data_type()
            )));
        }
        columns.push((position, i, source));
    }
    if let Some(c) = schema.columns.iter().enumerate().find_map(|(i, c)| {
        let open = !c.nullable && c.generated.is_none() && (c.default.is_none() || c.identity());
        (open && !columns.iter().any(|x| x.1 == i)).then_some(c)
    }) {
        return Err(Error::invalid(format!(
            "the file lacks the required column {}",
            c.name
        )));
    }
    columns.retain(|x| schema.columns[x.1].generated.is_none());
    let mut rows = vec![];
    for batch in builder.build().map_err(|e| bad(&e))? {
        let batch = batch.map_err(|e| bad(&e))?;
        let start = rows.len();
        rows.resize_with(start + batch.num_rows(), || {
            Vec::with_capacity(columns.len())
        });
        for &(position, i, source) in &columns {
            let c = &schema.columns[i];
            let named = |e: Error| e.context(&format!("column {}", c.name));
            let values = columnar::decode(source, batch.column(position)).map_err(named)?;
            for (row, v) in rows[start..].iter_mut().zip(values) {
                // An absent tag is part of the key and never an explicit NULL.
                if v != Value::Null || c.role != Role::Tag {
                    row.push((i, c.kind.cast(v).map_err(named)?));
                } else {
                    c.check(&v)?;
                }
            }
        }
    }
    Ok(rows)
}

fn describe_key(schema: &Schema, row: &Row) -> String {
    schema
        .primary
        .iter()
        .filter(|&&i| row[i] != Value::Null)
        .map(|&i| format!("{}={}", schema.columns[i].name, row[i]))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The change for one batch and its number of rows. Runs on the leader against
/// one state, whose version guards the commit.
fn change(
    db: &Database,
    table: &Table,
    rows: Vec<Vec<(usize, Value)>>,
    existing: Existing,
    policy: Option<&active::Policy>,
) -> Result<Option<(usize, Change)>> {
    let s = &table.schema;
    if rows.len().saturating_mul(s.columns.len()) > MAX_COMMAND / std::mem::size_of::<Value>() {
        return Err(Error::limit("commit too large"));
    }
    if !s.series
        && existing == Existing::Replace
        && let Some(row) = rows.first()
        && let Some(c) = s.columns.iter().enumerate().find_map(|(i, c)| {
            (c.generated.is_none() && !row.iter().any(|v| v.0 == i)).then_some(c)
        })
    {
        return Err(Error::invalid(format!(
            "replacing rows needs every column, the file lacks {}",
            c.name
        )));
    }
    // Columns that the file lacks get their default, as in an INSERT.
    let mut empty = vec![Value::Null; s.columns.len()];
    if !s.series {
        for (v, c) in empty.iter_mut().zip(&s.columns) {
            *v = crate::sql::dml::default(c)?;
        }
    }
    let mut seen = BTreeSet::new();
    let mut points = Points::new();
    let mut kept = vec![];
    let mut keyed = Vec::with_capacity(rows.len());
    for values in rows {
        let mut row = empty.clone();
        for (i, v) in &values {
            if !s.series || s.primary.contains(i) {
                row[*i] = v.clone();
            }
        }
        keyed.push((s.key(&row)?, row, values));
    }
    let prior = match existing {
        Existing::Replace => table.prior([])?,
        _ => table.prior(keyed.iter().map(|(key, ..)| key))?,
    };
    for (key, row, values) in keyed {
        if existing != Existing::Replace
            && (table.exists_with(&prior, &key) || !seen.insert(key.clone()))
        {
            if existing == Existing::Skip {
                continue;
            }
            return Err(Error::new(
                "23505",
                format!("a row with {} already exists", describe_key(s, &row)),
            ));
        }
        if s.series {
            kept.push(values);
        } else {
            points.insert(key, row);
        }
    }
    let count = kept.len().max(points.len());
    if count == 0 {
        return Ok(None);
    }
    if policy.is_some() && s.series {
        return Ok(Some((count, active::observations(s, kept)?)));
    }
    let rows = if s.series {
        ingest::merge_batch(Some(table), s, kept)?
    } else {
        ingest::mutations(s, points)?
    };
    for m in &rows {
        if let Some(row) = &m.row {
            db.check_view_tags(&s.name, row)?;
        }
    }
    Ok(Some((count, Change::write(s, rows))))
}

async fn import(
    AxumState(app): AxumState<App>,
    remote: Remote,
    headers: HeaderMap,
    Query(q): Query<Target>,
    data: Bytes,
) -> Result<Json<J>> {
    let id = admin(&app, remote, &headers, &q.db).await?;
    app.node.allow_write().map_err(Error::public_write_gate)?;
    let token = match headers.get("idempotency-key") {
        Some(key) => {
            let key = key
                .to_str()
                .map_err(|_| Error::invalid("invalid request ID"))?;
            let mut body = format!("{}\0{}\0{:?}\0", q.db, q.table, q.existing).into_bytes();
            body.extend_from_slice(&data);
            Some(Token::new(&id.id, key, &body)?)
        }
        None => None,
    };
    // Line Protocol and imports inherit stored fields, so they take turns.
    let mut turn = Some(
        tokio::time::timeout(Duration::from_secs(10), app.ingest_lock.lock())
            .await
            .map_err(|_| Error::new("53300", "ingestion is busy"))?,
    );
    let state = app.node.read().await?;
    if let Some(t) = &token
        && let Some(old) = state.receipt(t, value::now())
    {
        app.node.wait_delivery(old?).await?;
        return Ok(Json(json!({ "repeated": true })));
    }
    let (db, name, existing) = (q.db.clone(), q.table.clone(), q.existing);
    let pinned = state.clone();
    let prepared = tokio::task::spawn_blocking(move || {
        let db = state.database(&db)?;
        let table = db.table(&name)?;
        let rows = decode(&table.schema, data)?;
        let total = rows.len();
        let policy = state.dual.as_ref().map(|j| &j.policy);
        let Some((count, change)) = change(db, table, rows, existing, policy)? else {
            return Ok((total, 0, None));
        };
        let mut command = Command::new(&db.name, state.index, vec![change]);
        command.token = token;
        command.check_size()?;
        Ok((total, count, Some(command)))
    });
    let (total, count, command) = prepared.await.map_err(Error::internal)??;
    if let Some(command) = command {
        crate::sql::constraints::check_rows(&pinned, &command).await?;
        drop(pinned);
        // As for Line Protocol, shared points must not wait for a remote copy in turn.
        if matches!(command.changes.first(), Some(Change::Observe(_))) {
            turn.take();
        }
        app.node
            .commit(command)
            .await
            .map_err(Error::public_write_gate)?;
    }
    Ok(Json(json!({ "written": count, "skipped": total - count })))
}
