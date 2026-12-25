//! Range-indexed native series runs. The replicated command owns its bytes.
//! No server ever opens a client path or depends on a shared filesystem.
use crate::{
    auth, columnar,
    engine::{Change, Command},
    error::{Error, Result},
    schema::{Key, Role, Schema, unsigned_time},
    server::App,
    sql::session::Backend,
    storage::{Block, Segment, hex},
    table::{Filter, Table},
    value::{Kind, Row},
};
use axum::{
    Json,
    extract::{Query, State},
    http::HeaderMap,
};
use bytes::Bytes;
use datafusion::arrow::{
    array::{
        Array, BooleanArray, Float64Array, RecordBatch, RecordBatchOptions, StringArray,
        TimestampNanosecondArray,
    },
    compute::filter_record_batch,
};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Meta {
    pub segment: Segment,
    pub start: i64,
    pub end: i64,
    pub version: u64,
}
#[derive(Debug)]
pub struct Run {
    pub meta: Meta,
    pub block: Arc<Block>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Import {
    pub table: String,
    pub id: String,
    pub revision: u64,
    pub data: Bytes,
    pub meta: Meta,
    #[serde(skip)]
    pub block: Option<Arc<Block>>,
}
#[derive(Deserialize)]
pub struct Target {
    db: String,
    table: String,
}

fn validate(schema: &Schema, data: Bytes) -> Result<Import> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(data.clone())
        .map_err(|e| Error::invalid(e.to_string()))?;
    let columns = schema.columns.len();
    let rows = builder.metadata().file_metadata().num_rows();
    if !schema.series
        || columns < 4
        || columns != builder.schema().fields().len()
        || !(1..=600000).contains(&rows)
        || builder
            .metadata()
            .row_groups()
            .iter()
            .map(|g| g.total_byte_size() as u64)
            .fold(0u64, u64::saturating_add)
            > 128 << 20
    {
        return Err(Error::invalid("expected a bounded series batch"));
    }
    for (i, c) in schema.columns.iter().enumerate() {
        let role = match i {
            0 => Role::Time,
            1..=3 => Role::Tag,
            _ => Role::Field,
        };
        if c.role != role
            || c.generated.is_some()
            || !matches!(c.kind, Kind::Time | Kind::Text | Kind::F64)
            || builder.schema().field(i) != &columnar::arrow_field(c, false)
            || (i < 4 && c.nullable)
            || (i > 0 && c.kind == Kind::Time)
        {
            return Err(Error::invalid(format!("bad bulk column {}", c.name)));
        }
    }
    let mut last: Option<(String, String, i64, u64)> = None;
    let (mut start, mut end, mut count) = (i64::MAX, i64::MIN, 0);
    for batch in builder
        .with_batch_size(32768)
        .build()
        .map_err(|e| Error::invalid(e.to_string()))?
    {
        let b = batch.map_err(|e| Error::invalid(e.to_string()))?;
        for (c, a) in schema.columns.iter().zip(b.columns()) {
            if !c.nullable && a.null_count() > 0 {
                return Err(Error::invalid("unexpected null"));
            }
            if let Some(v) = a.as_any().downcast_ref::<Float64Array>()
                && v.iter().flatten().any(|n| !n.is_finite())
            {
                return Err(Error::invalid("nonfinite field"));
            }
        }
        let times = b
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(|| Error::invalid("missing time"))?;
        let [Some(a), Some(k), Some(o)] =
            [1, 2, 3].map(|i| b.column(i).as_any().downcast_ref::<StringArray>())
        else {
            return Err(Error::invalid("expected text tags"));
        };
        for i in 0..b.num_rows() {
            let (tag, kind, t, n) = (a.value(i), k.value(i), times.value(i), o.value(i));
            if tag.is_empty()
                || kind.is_empty()
                || tag.contains('\0')
                || kind.contains('\0')
                || tag.len() + kind.len() + n.len() + 17 > crate::schema::MAX_KEY
            {
                return Err(Error::invalid("bad bulk tag"));
            }
            let key = (tag, kind, t);
            if let Some((x, y, z, prev)) = &mut last {
                let old = (x.as_str(), y.as_str(), *z);
                if key < old {
                    return Err(Error::invalid("unordered series"));
                }
                *prev = if key == old { *prev + 1 } else { 1 };
                if *x != tag {
                    x.clear();
                    x.push_str(tag)
                }
                if *y != kind {
                    y.clear();
                    y.push_str(kind)
                }
                *z = t;
            } else {
                last = Some((tag.into(), kind.into(), t, 1))
            }
            if n.starts_with('0')
                || n.starts_with('+')
                || n.parse::<u64>().ok() != last.as_ref().map(|p| p.3)
            {
                return Err(Error::invalid("invalid occurrence"));
            }
            start = start.min(t);
            end = end.max(t);
            count += 1;
        }
    }
    if count != rows {
        return Err(Error::invalid("incomplete batch"));
    }
    let segment = Segment {
        hash: hex(&Sha256::digest(&data)),
        size: data.len() as u64,
        rows: rows as usize,
        columns,
    };
    Ok(Import {
        table: schema.name.clone(),
        id: schema.id.clone(),
        revision: schema.revision,
        data,
        meta: Meta {
            segment,
            start,
            end,
            version: 0,
        },
        block: None,
    })
}

pub async fn inventory(
    State(app): State<App>,
    headers: HeaderMap,
    Query(target): Query<Target>,
) -> Result<Json<Value>> {
    if !auth::authenticate(&app.node.config, &headers)?.cluster_admin() {
        return Err(Error::forbidden());
    }
    let state = app.node.read().await?;
    let t = state.table(&target.db, &target.table)?;
    Ok(Json(
        json!({"rows":t.rows,"index":state.index,"runs":t.runs.values().map(|r|&r.meta).collect::<Vec<_>>()}),
    ))
}
pub async fn import(
    State(app): State<App>,
    headers: HeaderMap,
    Query(target): Query<Target>,
    data: Bytes,
) -> Result<Json<Value>> {
    if !auth::authenticate(&app.node.config, &headers)?.cluster_admin() {
        return Err(Error::forbidden());
    }
    let state = app.node.read().await?;
    let t = state.table(&target.db, &target.table)?;
    let schema = t.schema.clone();
    let b = tokio::task::spawn_blocking(move || validate(&schema, data))
        .await
        .map_err(Error::internal)??;
    let hash = b.meta.segment.hash.clone();
    if !t.available(&b.meta)? {
        return Ok(Json(json!({"hash":hash,"affected":0,"index":state.index})));
    }
    let cmd = Command::new(&target.db, state.index, vec![Change::Bulk(b)]);
    drop(state);
    let result = app.node.commit(cmd).await?;
    Ok(Json(
        json!({"hash":hash,"affected":result.affected,"index":result.index}),
    ))
}
impl Table {
    fn available(&self, m: &Meta) -> Result<bool> {
        if m.start > m.end || !self.schema.series || m.segment.columns != self.schema.columns.len()
        {
            return Err(Error::invalid("invalid run"));
        }
        if let Some((_, r)) = self.runs.range(..=m.end).next_back()
            && r.meta.end >= m.start
        {
            if r.meta.segment == m.segment && r.meta.start == m.start && r.meta.end == m.end {
                return Ok(false);
            }
            return Err(Error::invalid("overlapping history"));
        }
        if self.occupied(m.start, m.end) {
            return Err(Error::invalid("range contains live data"));
        }
        Ok(true)
    }
    pub(crate) fn sealed(&self, k: &Key) -> bool {
        !self.runs.is_empty()
            && unsigned_time(&k.bytes).is_some_and(|t| {
                self.runs
                    .range(..=t)
                    .next_back()
                    .is_some_and(|(_, r)| r.meta.end >= t)
            })
    }
    pub(crate) fn attach(&mut self, meta: Meta, block: Arc<Block>) -> Result<u64> {
        if !self.available(&meta)? {
            return Ok(0);
        }
        let n = meta.segment.rows as u64;
        self.rows += n;
        self.last_write = meta.version;
        self.directory = Default::default();
        self.runs.insert(meta.start, Arc::new(Run { meta, block }));
        Ok(n)
    }
    pub fn visit(
        &self,
        f: &Filter,
        cols: &[usize],
        mut emit: impl FnMut(Vec<Row>) -> Result<bool>,
    ) -> Result<()> {
        if !self.runs.is_empty() {
            let kinds = cols
                .iter()
                .map(|&i| self.schema.columns[i].kind)
                .collect::<Vec<_>>();
            let mut more = true;
            self.bulk_batches(f, cols, |b| {
                more = emit(columnar::rows(&b, &kinds)?)?;
                Ok(more)
            })?;
            if !more {
                return Ok(());
            }
        }
        self.visit_regular(f, cols, emit)
    }
    // Segment intervals are disjoint, but rows inside a segment are tag-major.
    // Find the boundary using only timestamps and predicate columns. Retain all
    // ties and any newer/older regular rows for the final DataFusion sort.
    pub(crate) fn bound_time_scan(
        &self,
        f: &mut Filter,
        mut need: usize,
        asc: bool,
        cancel: impl Fn() -> bool,
    ) -> Result<()> {
        let mut probe = f.clone();
        let mut runs = self.runs.range(..=f.end);
        while let Some((_, run)) = if asc { runs.next() } else { runs.next_back() } {
            if cancel() {
                return Ok(());
            }
            if run.meta.end < f.start {
                if asc { continue } else { break }
            }
            probe.start = f.start.max(run.meta.start);
            probe.end = f.end.min(run.meta.end);
            if probe.tags.is_empty()
                && probe.start == run.meta.start
                && probe.end == run.meta.end
                && run.meta.segment.rows < need
            {
                need -= run.meta.segment.rows;
                continue;
            }
            let mut times = Vec::new();
            self.bulk_batches(&probe, &[0], |batch| {
                let a = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| Error::internal("bad time column"))?;
                times.extend_from_slice(a.values());
                Ok(!cancel())
            })?;
            if times.len() >= need {
                let pos = if asc { need - 1 } else { times.len() - need };
                let cutoff = *times.select_nth_unstable(pos).1;
                if asc {
                    f.end = cutoff
                } else {
                    f.start = cutoff
                }
                break;
            }
            need -= times.len();
        }
        Ok(())
    }
    pub(crate) fn bulk_batches(
        &self,
        f: &Filter,
        cols: &[usize],
        mut emit: impl FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<()> {
        if self.runs.is_empty() || f.start > f.end {
            return Ok(());
        }
        let schema = Arc::new(arrow_schema::Schema::new(
            cols.iter()
                .map(|&i| columnar::arrow_field(&self.schema.columns[i], false))
                .collect::<Vec<_>>(),
        ));
        for (_, r) in self
            .runs
            .range(..=f.end)
            .rev()
            .take_while(|(_, r)| r.meta.end >= f.start)
        {
            let time = f.start > r.meta.start || f.end < r.meta.end;
            let tags = !f.tags.is_empty() || !f.patterns.is_empty();
            if cols.is_empty() && !time && !tags {
                let options = RecordBatchOptions::new().with_row_count(Some(r.meta.segment.rows));
                if !emit(
                    RecordBatch::try_new_with_options(schema.clone(), vec![], &options)
                        .map_err(Error::internal)?,
                )? {
                    break;
                }
                continue;
            }
            let reader = ParquetRecordBatchReaderBuilder::try_new(r.block.checked_file(false)?)
                .map_err(Error::internal)?;
            let mut needed = cols.to_vec();
            if time {
                needed.push(0)
            }
            needed.extend(f.tags.keys().copied());
            needed.extend(f.patterns.iter().map(|p| p.0));
            needed.sort_unstable();
            needed.dedup();
            let groups = reader
                .metadata()
                .row_groups()
                .iter()
                .enumerate()
                .filter_map(|(i, g)| {
                    if time
                        && let Some(parquet::file::statistics::Statistics::Int64(s)) =
                            g.column(0).statistics()
                        && (s.min_opt().is_some_and(|&v| v > f.end)
                            || s.max_opt().is_some_and(|&v| v < f.start))
                    {
                        return None;
                    }
                    for (&col, v) in &f.tags {
                        if let Some(stat) = g.column(col).statistics()
                            && (stat.min_bytes_opt().is_some_and(|s| s > v.as_bytes())
                                || stat.max_bytes_opt().is_some_and(|s| s < v.as_bytes()))
                        {
                            return None;
                        }
                    }
                    Some(i)
                })
                .collect();
            let mask = ProjectionMask::roots(reader.parquet_schema(), needed.iter().copied());
            let ix = |i: usize| needed.binary_search(&i).unwrap();
            for batch in reader
                .with_projection(mask)
                .with_row_groups(groups)
                .with_batch_size(8192)
                .build()
                .map_err(Error::internal)?
            {
                let mut b = batch.map_err(Error::internal)?;
                if time || tags {
                    let keep = BooleanArray::from_iter((0..b.num_rows()).map(|j| {
                        let label = |i| {
                            b.column(ix(i))
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(j)
                        };
                        Some(
                            (!time
                                || (f.start..=f.end).contains(
                                    &b.column(ix(0))
                                        .as_any()
                                        .downcast_ref::<TimestampNanosecondArray>()
                                        .unwrap()
                                        .value(j),
                                ))
                                && f.tags.iter().all(|(&i, v)| label(i) == v)
                                && f.patterns
                                    .iter()
                                    .all(|(i, re, positive)| re.is_match(label(*i)) == *positive),
                        )
                    }));
                    b = filter_record_batch(&b, &keep).map_err(Error::internal)?;
                }
                if b.num_rows() == 0 {
                    continue;
                }
                let arrays = cols.iter().map(|&i| b.column(ix(i)).clone()).collect();
                let options = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
                if !emit(
                    RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
                        .map_err(Error::internal)?,
                )? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}
