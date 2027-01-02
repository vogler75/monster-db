//! Range-indexed native series runs. The replicated command owns its bytes.
//! No server ever opens a client path or depends on a shared filesystem.
use crate::{
    auth, columnar,
    engine::{Change, Command},
    error::{Error, Result},
    schema::{DAY, Key, Schema, unsigned_time},
    server::App,
    sql::session::Backend,
    storage::{Block, Segment, hex},
    table::{Filter, Table},
    value::Row,
};
use axum::{
    Json,
    extract::{Query, State},
    http::HeaderMap,
};
use bytes::Bytes;
use datafusion::arrow::{
    array::{
        Array, BooleanArray, RecordBatch, RecordBatchOptions, StringArray,
        TimestampNanosecondArray, new_null_array,
    },
    compute::filter_record_batch,
};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Weak},
};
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
    /// Rows per UTC day, counted on first use. The run itself never changes.
    pub(crate) days: std::sync::OnceLock<Vec<(i64, u64)>>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Import {
    pub table: String,
    pub id: String,
    pub revision: u64,
    pub data: Bytes,
    pub meta: Meta,
    /// Columns used by each measurement of a shared table.
    #[serde(default)]
    pub measurements: BTreeMap<String, BTreeSet<u16>>,
    #[serde(skip)]
    pub block: Option<Arc<Block>>,
}
#[derive(Deserialize)]
pub struct Target {
    db: String,
    table: String,
}

fn check_cell(c: &crate::schema::Column, v: &crate::value::Value) -> Result<()> {
    use crate::value::Value::*;
    c.check(v)?;
    match v {
        Float(x) if !x.is_finite() => Err(Error::invalid("nonfinite field")),
        Text(s) if s.contains('\0') => Err(Error::invalid("invalid text")),
        Json(s) | Jsonb(s) if c.kind.parse(s)? != *v => {
            Err(Error::invalid("noncanonical document"))
        }
        Decimal(s) => c.kind.parse(s).map(|_| ()),
        _ => Ok(()),
    }
}

pub(crate) fn validate(schema: &Schema, data: Bytes) -> Result<Import> {
    if !schema.series {
        return Err(Error::invalid("bulk imports require a time-series table"));
    }
    if data.len() > 8 << 20 {
        return Err(Error::limit("bulk upload exceeds 8 MiB"));
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(data.clone())
        .map_err(|e| Error::invalid(e.to_string()))?;
    let columns = schema.columns.len();
    let rows = builder.metadata().file_metadata().num_rows();
    if columns != builder.schema().fields().len() {
        return Err(Error::invalid(format!(
            "expected {columns} columns, received {}",
            builder.schema().fields().len()
        )));
    }
    if !(1..=600000).contains(&rows)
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
    let mut generated = vec![];
    for (i, c) in schema.columns.iter().enumerate() {
        let expected = columnar::arrow_field(c, false);
        let actual = builder.schema().field(i);
        if actual != &expected {
            return Err(Error::invalid(format!(
                "bulk column {} expected {} {:?} nullable={} metadata={:?}, received {} {:?} nullable={}",
                i + 1,
                c.name,
                expected.data_type(),
                expected.is_nullable(),
                expected.metadata(),
                actual.name(),
                actual.data_type(),
                actual.is_nullable()
            )));
        }
        if c.generated.is_some() {
            generated.push(i);
        }
    }
    let time = schema
        .time()
        .ok_or_else(|| Error::invalid("missing time"))?;
    let kinds = schema.columns.iter().map(|c| c.kind).collect::<Vec<_>>();
    let mut keys = BTreeSet::new();
    let mut measurements = BTreeMap::<String, BTreeSet<u16>>::new();
    let mut key_bytes = 0usize;
    let (mut start, mut end, mut count) = (i64::MAX, i64::MIN, 0);
    for batch in builder
        .with_batch_size(4096)
        .build()
        .map_err(|e| Error::invalid(e.to_string()))?
    {
        let batch = batch
            .map_err(|e| Error::invalid(format!("batch starting at row {}: {e}", count + 1)))?;
        for mut row in columnar::rows(&batch, &kinds)? {
            let pos = count + 1;
            for (c, v) in schema.columns.iter().zip(&row) {
                check_cell(c, v).map_err(|e| {
                    Error::new(
                        &e.code,
                        format!("row {pos}, column {} ({:?}): {}", c.name, c.kind, e.message),
                    )
                })?;
            }
            if !generated.is_empty() {
                // Recompute only on the decoded working row. Preserve the uploaded bytes.
                let supplied = generated
                    .iter()
                    .map(|&i| std::mem::take(&mut row[i]))
                    .collect::<Vec<_>>();
                schema
                    .complete(&mut row)
                    .map_err(|e| Error::new(&e.code, format!("row {pos}: {}", e.message)))?;
                for (&i, value) in generated.iter().zip(supplied) {
                    if value != row[i] {
                        return Err(Error::invalid(format!(
                            "row {pos}, generated column {} does not match document",
                            schema.columns[i].name
                        )));
                    }
                }
            }
            let crate::value::Value::Time(ts) = row[time] else {
                return Err(Error::invalid("missing time"));
            };
            let key = schema
                .key(&row)
                .map_err(|e| Error::new(&e.code, format!("row {pos}: {}", e.message)))?
                .bytes;
            key_bytes += key.len() + 48;
            if key_bytes > 96 << 20 {
                return Err(Error::limit("bulk key budget exceeded"));
            }
            if !keys.insert(key) {
                return Err(Error::invalid(format!(
                    "row {pos}: duplicate time and tag key"
                )));
            }
            if let Some(m) = schema.measurement()
                && let Some(name) = row[m].text()
            {
                if !measurements.contains_key(name) {
                    measurements.insert(name.to_owned(), BTreeSet::new());
                }
                let used = measurements.get_mut(name).expect("inserted");
                used.extend(
                    (0..row.len())
                        .filter(|&i| i != m && i != time && row[i] != crate::value::Value::Null)
                        .map(|i| i as u16),
                );
            }
            start = start.min(ts);
            end = end.max(ts);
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
        place: None,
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
        measurements,
        block: None,
    })
}

pub async fn inventory(
    State(app): State<App>,
    headers: HeaderMap,
    Query(target): Query<Target>,
) -> Result<Json<Value>> {
    if !auth::authenticate(&app.node.config, &headers)
        .await?
        .cluster_admin()
    {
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
    if !auth::authenticate(&app.node.config, &headers)
        .await?
        .cluster_admin()
    {
        return Err(Error::forbidden());
    }
    app.node.allow_write().map_err(Error::public_write_gate)?;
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
    let result = app
        .node
        .commit(cmd)
        .await
        .map_err(Error::public_write_gate)?;
    Ok(Json(
        json!({"hash":hash,"affected":result.affected,"index":result.index}),
    ))
}
impl Run {
    /// Whether a time lies within this run, so that a part of it is older.
    pub(crate) fn starts_before(&self, before: i64) -> bool {
        self.meta.start < before && self.meta.end >= before
    }
    pub(crate) fn uncut(&self) -> Error {
        let start = crate::value::Value::Time(self.meta.start);
        Error::unsupported(format!(
            "the limit is within imported history, which is only deleted as a whole, use {start}"
        ))
    }
}
/// Uploads to put into one pack. Their files stay open to readers.
pub(crate) struct Packing {
    table: String,
    runs: Vec<Arc<Run>>,
}
/// The same uploads in their pack, which is not part of the table yet.
pub(crate) struct PackedRuns {
    table: String,
    runs: Vec<(Weak<Run>, Arc<Run>)>,
    pub path: PathBuf,
    pub size: u64,
}
impl Packing {
    pub fn paths(&self) -> Vec<PathBuf> {
        self.runs.iter().map(|r| r.block.path.clone()).collect()
    }
    pub fn run(self, dir: &Path, step: &dyn Fn(u64, u64) -> Result<()>) -> Result<PackedRuns> {
        let total = self.runs.iter().map(|r| r.meta.segment.size).sum();
        let copied = std::cell::Cell::new(0);
        let mut members = vec![];
        for r in &self.runs {
            r.block.confirm()?;
            members.push((r.meta.segment.clone(), r.block.checked_file(false)?));
        }
        let (path, placed) = crate::pack::write(dir, &members, &|bytes| {
            copied.set(copied.get() + bytes);
            step(copied.get(), total)
        })?;
        let mut runs = vec![];
        let mut size = 0;
        for (old, segment) in self.runs.iter().zip(placed) {
            size = segment.place.as_ref().map_or(0, |p| p.pack.size);
            let run = Run {
                block: Block::verified_block(path.clone(), segment.clone())?,
                meta: Meta {
                    segment,
                    ..old.meta.clone()
                },
                days: old.days.clone(),
            };
            runs.push((Arc::downgrade(old), Arc::new(run)));
        }
        Ok(PackedRuns {
            table: self.table,
            runs,
            path,
            size,
        })
    }
}
impl Table {
    /// Pin uploads by start and hash. Nothing if one is gone or already packed.
    pub(crate) fn packing(&self, wanted: &[(i64, String)]) -> Option<Packing> {
        let find = |(start, hash): &(i64, String)| {
            let run = self.runs.get(start)?;
            let segment = &run.meta.segment;
            (&segment.hash == hash && segment.place.is_none()).then(|| run.clone())
        };
        Some(Packing {
            table: self.schema.id.clone(),
            runs: wanted.iter().map(find).collect::<Option<_>>()?,
        })
    }
    /// Read uploads from their pack from now on. Some can have been deleted in
    /// the meantime. False if the pack would not save a file.
    pub(crate) fn place_runs(&mut self, packed: &PackedRuns) -> bool {
        if self.schema.id != packed.table {
            return false;
        }
        let live = packed
            .runs
            .iter()
            .filter(|(old, new)| {
                let run = self.runs.get(&new.meta.start);
                run.is_some_and(|run| std::ptr::eq(Arc::as_ptr(run), old.as_ptr()))
            })
            .map(|(_, new)| new.clone())
            .collect::<Vec<_>>();
        if live.len() < 2 {
            return false;
        }
        for run in live {
            self.runs.insert(run.meta.start, run);
        }
        true
    }
    /// Take the places of uploads from a checkpoint.
    pub(crate) fn adopt_runs(&mut self, older: &Table) {
        if self.runs.ptr_eq(&older.runs) {
            return;
        }
        for (start, run) in &older.runs {
            let segment = &run.meta.segment;
            if segment.place.is_some()
                && self.runs.get(start).is_some_and(|current| {
                    !Arc::ptr_eq(current, run)
                        && current.meta.segment == *segment
                        && current.meta.version == run.meta.version
                })
            {
                self.runs.insert(*start, run.clone());
            }
        }
    }
    fn available(&self, m: &Meta) -> Result<bool> {
        if m.start > m.end || !self.schema.series || m.segment.columns > self.schema.columns.len() {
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
        if self.occupied(m.start, m.end)? {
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
        self.runs.insert(
            meta.start,
            Arc::new(Run {
                meta,
                block,
                days: Default::default(),
            }),
        );
        Ok(n)
    }
    fn run_days<'a>(&self, run: &'a Run) -> Result<&'a [(i64, u64)]> {
        if let Some(days) = run.days.get() {
            return Ok(days);
        }
        let time = self
            .schema
            .time()
            .ok_or_else(|| Error::internal("missing time"))?;
        let filter = Filter {
            start: run.meta.start,
            end: run.meta.end,
            ..Default::default()
        };
        let mut days = std::collections::BTreeMap::new();
        self.bulk_batches(&filter, &[time], |batch| {
            let times = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::internal("bad time column"))?;
            for ts in times.values() {
                *days.entry(ts.div_euclid(DAY)).or_insert(0) += 1;
            }
            Ok(true)
        })?;
        Ok(run.days.get_or_init(|| days.into_iter().collect()))
    }
    /// UTC days of the first and last row in each sealed run.
    pub(crate) fn run_edges(&self) -> impl Iterator<Item = i64> + '_ {
        self.runs
            .values()
            .flat_map(|r| [r.meta.start.div_euclid(DAY), r.meta.end.div_euclid(DAY)])
    }
    /// First and last UTC day that can hold rows.
    pub(crate) fn day_span(&self) -> Option<(i64, i64)> {
        let parts = self.part_days();
        let runs = self
            .runs
            .values()
            .map(|r| (r.meta.start.div_euclid(DAY), r.meta.end.div_euclid(DAY)));
        parts
            .into_iter()
            .chain(runs)
            .reduce(|a, b| (a.0.min(b.0), a.1.max(b.1)))
    }
    /// Count live rows per period of whole UTC days. Regular rows come from the
    /// key index and sealed runs from their manifest. Only a run crossing a
    /// boundary needs its time column.
    pub(crate) fn rows_per<K: Ord>(
        &self,
        days: std::ops::RangeInclusive<i64>,
        period: impl Fn(i64) -> K,
        cancelled: impl Fn() -> bool,
    ) -> Result<std::collections::BTreeMap<K, u64>> {
        let mut out = std::collections::BTreeMap::new();
        let mut add = |day, rows| {
            if rows > 0 {
                *out.entry(period(day)).or_insert(0) += rows;
            }
        };
        for (day, rows) in self.part_rows(days.clone()) {
            if cancelled() {
                return Err(Error::new("57014", "query cancelled"));
            }
            add(day, rows);
        }
        for run in self.runs.values() {
            let first = run.meta.start.div_euclid(DAY);
            let last = run.meta.end.div_euclid(DAY);
            if last < *days.start() || first > *days.end() {
                continue;
            }
            if cancelled() {
                return Err(Error::new("57014", "query cancelled"));
            }
            if days.contains(&first) && days.contains(&last) && period(first) == period(last) {
                add(first, run.meta.segment.rows as u64);
                continue;
            }
            for &(day, rows) in self.run_days(run)? {
                if days.contains(&day) {
                    add(day, rows);
                }
            }
        }
        Ok(out)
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
        mut opened: impl FnMut(i64),
    ) -> Result<()> {
        // Regular and sealed rows are disjoint, so enough rows in either one
        // give a valid boundary. The regular rows are the cheaper ones to count.
        let regular = if f.by_tag() {
            self.tagged_bound(f, need, asc, &cancel)
        } else {
            self.regular_bound(f.start, f.end, need, asc)
        };
        if let Some(t) = regular {
            if asc { f.end = t } else { f.start = t }
        }
        let holding = self.runs_holding(f);
        let mut probe = f.clone();
        let mut runs = self.runs.range(..=f.end);
        while let Some((start, run)) = if asc { runs.next() } else { runs.next_back() } {
            if cancel() {
                return Ok(());
            }
            if holding.as_ref().is_some_and(|h| !h.contains(start)) {
                continue;
            }
            if run.meta.end < f.start {
                if asc { continue } else { break }
            }
            probe.start = f.start.max(run.meta.start);
            probe.end = f.end.min(run.meta.end);
            if !probe.by_tag()
                && probe.start == run.meta.start
                && probe.end == run.meta.end
                && run.meta.segment.rows < need
            {
                need -= run.meta.segment.rows;
                continue;
            }
            let mut times = Vec::new();
            self.held_batches(
                &probe,
                holding.as_ref(),
                &mut opened,
                &[self
                    .schema
                    .time()
                    .ok_or_else(|| Error::internal("missing time"))?],
                |batch| {
                    let a = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| Error::internal("bad time column"))?;
                    times.extend_from_slice(a.values());
                    Ok(!cancel())
                },
            )?;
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
        emit: impl FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<()> {
        self.counted_batches(f, cols, |_| (), emit)
    }
    /// Also reports the start of each run whose file is opened.
    pub(crate) fn counted_batches(
        &self,
        f: &Filter,
        cols: &[usize],
        opened: impl FnMut(i64),
        emit: impl FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<()> {
        self.held_batches(f, self.runs_holding(f).as_ref(), opened, cols, emit)
    }
    /// Reads only the runs in `holding`, or all of them if it is unknown which
    /// ones have matching tags.
    fn held_batches(
        &self,
        f: &Filter,
        holding: Option<&HashSet<i64>>,
        mut opened: impl FnMut(i64),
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
        let time_idx = self
            .schema
            .time()
            .ok_or_else(|| Error::internal("missing time"))?;
        // Neighbours are often in the same pack. Keep its handle between them.
        let mut _handle = None;
        for (_, r) in self
            .runs
            .range(..=f.end)
            .rev()
            .take_while(|(_, r)| r.meta.end >= f.start)
            .filter(|(start, _)| holding.is_none_or(|h| h.contains(start)))
        {
            let time = f.start > r.meta.start || f.end < r.meta.end;
            let tags = f.by_tag();
            // Columns added after this import have no values in it.
            let stored = r.meta.segment.columns;
            if f.present.iter().any(|&i| i >= stored)
                || f.tags.iter().any(|(&i, v)| i >= stored && !v.is_empty())
                || f.sets.iter().any(|s| s.0 >= stored)
                || f.patterns
                    .iter()
                    .any(|(i, re, positive)| *i >= stored && re.is_match("") != *positive)
            {
                continue;
            }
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
            opened(r.meta.start);
            let file = r.block.checked_file(false)?;
            _handle = Some(file.clone());
            #[cfg(feature = "test-controls")]
            let file = crate::scan_stats::Source(file, true);
            let reader = ParquetRecordBatchReaderBuilder::try_new(file).map_err(Error::internal)?;
            let mut needed = cols.to_vec();
            if time {
                needed.push(time_idx)
            }
            needed.extend(f.tags.keys().copied());
            needed.extend(f.patterns.iter().map(|p| p.0));
            needed.extend(f.sets.iter().map(|s| s.0));
            needed.retain(|&i| i < stored);
            needed.sort_unstable();
            needed.dedup();
            let groups: Vec<usize> = reader
                .metadata()
                .row_groups()
                .iter()
                .enumerate()
                .filter_map(|(i, g)| {
                    if time
                        && let Some(parquet::file::statistics::Statistics::Int64(s)) =
                            g.column(time_idx).statistics()
                        && (s.min_opt().is_some_and(|&v| v > f.end)
                            || s.max_opt().is_some_and(|&v| v < f.start))
                    {
                        return None;
                    }
                    for (&col, v) in f.tags.iter().filter(|t| *t.0 < stored) {
                        if let Some(stat) = g.column(col).statistics()
                            && (stat.min_bytes_opt().is_some_and(|s| s > v.as_bytes())
                                || stat.max_bytes_opt().is_some_and(|s| s < v.as_bytes()))
                        {
                            return None;
                        }
                    }
                    if f.present.iter().any(|&col| {
                        g.column(col)
                            .statistics()
                            .and_then(|s| s.null_count_opt())
                            .is_some_and(|n| n == g.num_rows() as u64)
                    }) {
                        return None;
                    }
                    for (col, set) in &f.sets {
                        if let Some(stat) = g.column(*col).statistics()
                            && !set.overlaps(stat.min_bytes_opt(), stat.max_bytes_opt())
                        {
                            return None;
                        }
                    }
                    Some(i)
                })
                .collect();
            #[cfg(feature = "test-controls")]
            crate::scan_stats::bulk_project(
                &r.block,
                needed.iter().map(|&i| self.schema.columns[i].name.clone()),
                &groups,
            );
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
                #[cfg(feature = "test-controls")]
                crate::scan_stats::bulk_decoded(b.num_rows());
                if time || tags {
                    let text = |i| {
                        b.column(ix(i))
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap()
                    };
                    let sets = f
                        .sets
                        .iter()
                        .map(|(i, set)| (text(*i), set))
                        .collect::<Vec<_>>();
                    let times = time.then(|| {
                        b.column(ix(time_idx))
                            .as_any()
                            .downcast_ref::<TimestampNanosecondArray>()
                            .unwrap()
                    });
                    let keep = BooleanArray::from_iter((0..b.num_rows()).map(|j| {
                        let label = |i| {
                            if i >= stored {
                                return "";
                            }
                            let a = text(i);
                            if a.is_null(j) { "" } else { a.value(j) }
                        };
                        Some(
                            times.is_none_or(|t| (f.start..=f.end).contains(&t.value(j)))
                                && f.tags.iter().all(|(&i, v)| label(i) == v)
                                && f.patterns
                                    .iter()
                                    .all(|(i, re, positive)| re.is_match(label(*i)) == *positive)
                                && sets
                                    .iter()
                                    .all(|(a, set)| !a.is_null(j) && set.contains(a.value(j))),
                        )
                    }));
                    b = filter_record_batch(&b, &keep).map_err(Error::internal)?;
                }
                #[cfg(feature = "test-controls")]
                crate::scan_stats::tally(true, 0, b.num_rows());
                if b.num_rows() == 0 {
                    continue;
                }
                let arrays = cols
                    .iter()
                    .zip(schema.fields())
                    .map(|(&i, field)| {
                        if i < stored {
                            b.column(ix(i)).clone()
                        } else {
                            new_null_array(field.data_type(), b.num_rows())
                        }
                    })
                    .collect();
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
