//! DataFusion provider over one pinned read view. Each reader has a bounded
//! channel and materializes only requested columns from the winning versions.
use super::joined::Joined;
use crate::{
    access::Bounds,
    columnar::{array, arrow_field},
    error::Error,
    schema::Role,
    table::{Filter, Table, TagSet},
    value::{Kind, Value},
};
use datafusion::logical_expr::{
    LogicalPlan,
    logical_plan::{FetchType, SkipType},
};
use datafusion::{
    arrow::{
        array::{RecordBatch, RecordBatchOptions},
        datatypes::{Schema, SchemaRef},
    },
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result, ScalarValue, Statistics, stats::Precision},
    execution::TaskContext,
    logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
        metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet},
        projection::ProjectionExec,
        stream::RecordBatchReceiverStream,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use datafusion::{
    common::tree_node::TreeNodeRecursion,
    physical_plan::{PhysicalExpr, StatisticsArgs},
};
use std::{cell::Cell, collections::HashSet, sync::Arc, time::Instant};

#[derive(Clone, Debug)]
struct TimeLimit {
    ascending: bool,
    rows: usize,
    tags: std::collections::BTreeMap<usize, String>,
}

fn string_literal(e: &Expr) -> Option<&str> {
    match e {
        Expr::Literal(
            ScalarValue::Utf8(Some(v))
            | ScalarValue::LargeUtf8(Some(v))
            | ScalarValue::Utf8View(Some(v)),
            _,
        ) => Some(v),
        _ => None,
    }
}
/// An exact case-sensitive match over Unicode scalar values. Unsupported
/// forms (collation, escapes, expressions) always retain the normal scan.
fn pattern(e: &Expr) -> Option<(&str, regex::Regex)> {
    let (column, expression) = match e {
        Expr::Like(l) if l.escape_char.is_none() && !l.negated && !l.case_insensitive => {
            let pat = string_literal(&l.pattern)?;
            if pat.contains('\\') || pat.len() > 4096 {
                return None;
            }
            let expr = regex::escape(pat).replace('%', ".*").replace('_', ".");
            (&*l.expr, expr)
        }
        _ => return None,
    };
    let Expr::Column(c) = column else { return None };
    let re = regex::RegexBuilder::new(&format!(r"\A(?:{expression})\z"))
        .dot_matches_new_line(true)
        .size_limit(1 << 20)
        .build()
        .ok()?;
    Some((&c.name, re))
}

/// A column that must have one of the listed values. DataFusion turns a short
/// `IN` list into `c = 'a' OR c = 'b'`.
fn members(e: &Expr) -> Option<(&str, Vec<&str>)> {
    match e {
        Expr::InList(l) if !l.negated => {
            let Expr::Column(c) = l.expr.as_ref() else {
                return None;
            };
            let values = l.list.iter().map(string_literal).collect::<Option<_>>()?;
            Some((&c.name, values))
        }
        Expr::BinaryExpr(b) if b.op == Operator::Eq => {
            let Expr::Column(c) = b.left.as_ref() else {
                return None;
            };
            Some((&c.name, vec![string_literal(&b.right)?]))
        }
        Expr::BinaryExpr(b) if b.op == Operator::Or => {
            let (name, mut values) = members(&b.left)?;
            let (other, more) = members(&b.right)?;
            values.extend(more);
            (name == other).then_some((name, values))
        }
        _ => None,
    }
}

/// Restrictions on a scan that no DataFusion filter expresses.
#[derive(Default)]
pub(super) struct Scan {
    pub limit: Option<usize>,
    pub sets: Vec<(usize, Arc<TagSet>)>,
}

#[derive(Debug)]
pub struct Source {
    discovery: Option<(i64, i64)>,
    table: Table,
    schema: SchemaRef,
    time_limit: std::sync::OnceLock<TimeLimit>,
    distinct_tags: std::sync::OnceLock<()>,
}
impl Source {
    // Restrict substitution to duplicate-insensitive plans with one native
    // relation and a projection of bare tag columns. DataFusion still handles
    // DISTINCT, ordering, offsets and limits over the combined result.
    pub(super) fn plan_distinct(plan: &LogicalPlan) -> Option<()> {
        use LogicalPlan as L;
        use datafusion::logical_expr::logical_plan::Distinct;
        let mut node = plan;
        if let L::Limit(l) = node {
            node = &l.input
        }
        if let L::Sort(s) = node {
            if !s.expr.iter().all(|e| matches!(e.expr, Expr::Column(_))) {
                return None;
            }
            node = &s.input
        }
        let L::Distinct(Distinct::All(input)) = node else {
            return None;
        };
        let L::Projection(p) = input.as_ref() else {
            return None;
        };
        node = &p.input;
        while let L::SubqueryAlias(a) = node {
            if a.schema.fields() != a.input.schema().fields() {
                return None;
            }
            node = &a.input;
        }
        let L::TableScan(scan) = node else {
            return None;
        };
        if !scan.filters.is_empty() || scan.fetch.is_some() {
            return None;
        }
        let provider = datafusion::datasource::source_as_provider(&scan.source).ok()?;
        let joined = provider.downcast_ref::<Joined>();
        let source = match joined {
            Some(j) => j.tag_rows()?,
            None => provider.downcast_ref::<Source>()?,
        };
        if source.table.directory.get()?.is_none() {
            return None;
        }
        for e in &p.expr {
            // A result alias changes the display name only. Check the
            // original column role even if the alias itself looks like a tag.
            let field = match e {
                Expr::Alias(alias) => alias.expr.as_ref(),
                _ => e,
            };
            let Expr::Column(c) = field else { return None };
            if joined.is_some_and(|j| j.lookup_column(&c.name)) {
                continue;
            }
            let i = source.column(joined, &c.name)?;
            if source.table.schema.columns[i].role != Role::Tag {
                return None;
            }
        }
        source.distinct_tags.set(()).ok()
    }
    // The session context and its providers are private to this statement.
    // Only prune a single scan whose order and complete predicate are proven.
    pub(crate) fn plan_time_limit(plan: &LogicalPlan) -> Option<()> {
        use LogicalPlan as L;
        let L::Limit(limit) = plan else { return None };
        let FetchType::Literal(Some(fetch)) = limit.get_fetch_type().ok()? else {
            return None;
        };
        let SkipType::Literal(skip) = limit.get_skip_type().ok()? else {
            return None;
        };
        let rows = fetch.checked_add(skip)?;
        if !(1..=65536).contains(&rows) {
            return None;
        }
        let L::Sort(sort) = limit.input.as_ref() else {
            return None;
        };
        let order = sort.expr.first()?;
        let Expr::Column(c) = &order.expr else {
            return None;
        };
        if !sort.expr.iter().all(|e| matches!(e.expr, Expr::Column(_))) {
            return None;
        }
        let mut node = sort.input.as_ref();
        let mut tags = vec![];
        let scan = loop {
            match node {
                L::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
                    node = &p.input
                }
                L::SubqueryAlias(a) if a.schema.fields() == a.input.schema().fields() => {
                    node = &a.input
                }
                L::Filter(f) => {
                    let Expr::BinaryExpr(e) = &f.predicate else {
                        return None;
                    };
                    let Expr::Column(k) = e.left.as_ref() else {
                        return None;
                    };
                    if e.op != Operator::Eq {
                        return None;
                    }
                    tags.push((&k.name, string_literal(&e.right)?));
                    node = &f.input;
                }
                L::TableScan(s) if s.filters.is_empty() && s.fetch.is_none() => break s,
                _ => return None,
            }
        };
        let provider = datafusion::datasource::source_as_provider(&scan.source).ok()?;
        let joined = provider.downcast_ref::<Joined>();
        let source = match joined {
            Some(j) => j.all_rows()?,
            None => provider.downcast_ref::<Source>()?,
        };
        let table = &source.table;
        table.schema.time()?;
        if source.column(joined, &c.name) != table.schema.time() {
            return None;
        }
        let mut predicates = std::collections::BTreeMap::new();
        for (name, value) in tags {
            let i = source.column(joined, name)?;
            if table.schema.columns[i].role != Role::Tag
                || predicates.insert(i, value.to_owned()).is_some()
            {
                return None;
            }
        }
        source
            .time_limit
            .set(TimeLimit {
                ascending: order.asc,
                rows,
                tags: predicates,
            })
            .ok()
    }

    pub(super) fn column(&self, joined: Option<&Joined>, name: &str) -> Option<usize> {
        match joined {
            Some(j) => j.source_column(name),
            None => self.table.schema.idx(name).ok(),
        }
    }
    pub(super) fn table(&self) -> &Table {
        &self.table
    }

    pub fn new(t: &Table) -> Self {
        Self {
            discovery: None,
            time_limit: Default::default(),
            distinct_tags: Default::default(),
            table: t.clone(),
            schema: Arc::new(Schema::new(
                t.schema
                    .columns
                    .iter()
                    .map(|c| arrow_field(c, false))
                    .collect::<Vec<_>>(),
            )),
        }
    }
    // Only for duplicate-insensitive tag discovery with simple conjunctive time bounds.
    pub(crate) fn discovery(t: &Table, bounds: (i64, i64)) -> Self {
        Self {
            discovery: Some(bounds),
            ..Self::new(t)
        }
    }
    pub(super) fn filter(&self, filters: &[Expr]) -> Filter {
        let schema = &self.table.schema;
        let mut f = Filter::default();
        let mut key = vec![Value::Null; schema.columns.len()];
        let mut bounds = Bounds::default();
        for filter in filters {
            if !schema.series
                && let Some((name, values)) = members(filter)
                && values.len() > 1
                && let Ok(i) = schema.idx(name)
                && schema.columns[i].kind == Kind::Text
            {
                let values = values.into_iter().map(|v| Value::Text(v.to_owned()));
                bounds.one_of(i, values.collect());
                continue;
            }
            if schema.series
                && let Some((name, re)) = pattern(filter)
                && let Ok(i) = schema.idx(name)
                && schema.columns[i].role == Role::Tag
            {
                f.patterns.push((i, re, true));
                continue;
            }
            // A single value is an equality, which can also find a whole key.
            if schema.series
                && let Some((name, values)) = members(filter)
                && values.len() > 1
                && let Ok(i) = schema.idx(name)
                && schema.columns[i].role == Role::Tag
            {
                f.sets.push((i, Arc::new(TagSet::new(values.into_iter()))));
                continue;
            }
            if let Expr::IsNotNull(e) = filter
                && let Expr::Column(c) = e.as_ref()
                && let Ok(i) = schema.idx(&c.name)
            {
                f.present.push(i);
                continue;
            }
            let Expr::BinaryExpr(e) = filter else {
                continue;
            };
            let (Expr::Column(c), Expr::Literal(v, _)) = (e.left.as_ref(), e.right.as_ref()) else {
                continue;
            };
            let Ok(i) = schema.idx(&c.name) else { continue };
            let col = &schema.columns[i];
            let literal = match v {
                ScalarValue::Utf8(Some(s))
                | ScalarValue::LargeUtf8(Some(s))
                | ScalarValue::Utf8View(Some(s))
                    if col.kind == Kind::Text =>
                {
                    Value::Text(s.clone())
                }
                ScalarValue::Int64(Some(n)) if col.kind == Kind::I64 => Value::Int(*n),
                ScalarValue::Int32(Some(n)) if col.kind == Kind::I32 => Value::Int(*n as i64),
                ScalarValue::UInt64(Some(n)) if col.kind == Kind::U64 => Value::Uint(*n),
                ScalarValue::TimestampNanosecond(Some(n), _) if col.kind == Kind::Time => {
                    Value::Time(*n)
                }
                _ => continue,
            };
            if col.role == Role::Time
                && let Value::Time(t) = literal
            {
                match e.op {
                    Operator::Gt => f.start = f.start.max(t.saturating_add(1)),
                    Operator::GtEq => f.start = f.start.max(t),
                    Operator::Lt => f.end = f.end.min(t.saturating_sub(1)),
                    Operator::LtEq => f.end = f.end.min(t),
                    Operator::Eq => {
                        f.start = f.start.max(t);
                        f.end = f.end.min(t);
                    }
                    _ => (),
                }
            }
            match e.op {
                Operator::Eq => bounds.equal(i, literal.clone()),
                Operator::Gt => bounds.above(i, literal.clone(), false),
                Operator::GtEq => bounds.above(i, literal.clone(), true),
                Operator::Lt => bounds.below(i, literal.clone(), false),
                Operator::LtEq => bounds.below(i, literal.clone(), true),
                _ => (),
            }
            if e.op == Operator::Eq {
                if col.role == Role::Tag
                    && let Value::Text(s) = &literal
                {
                    f.tags.insert(i, s.clone());
                }
                key[i] = literal;
            }
        }
        if schema.primary.iter().all(|&i| key[i] != Value::Null) {
            f.key = schema.key(&key).ok()
        } else {
            f.access = bounds.choose(schema, &self.table.orders());
        }
        f
    }
}
#[async_trait::async_trait]
impl TableProvider for Source {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let cols = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| self.table.columns());
        let scan = Scan {
            limit,
            ..Scan::default()
        };
        self.plan(cols, filters, scan)
    }
}
impl Source {
    pub(super) fn plan(
        &self,
        cols: Vec<usize>,
        filters: &[Expr],
        Scan { limit, sets }: Scan,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(self.schema.project(&cols)?);
        // The pinned table counts live keys, including pending versions and
        // sealed history. A filtered or limited scan can have fewer rows.
        let cardinality_only = cols.is_empty()
            && filters.is_empty()
            && sets.is_empty()
            && limit.is_none()
            && self.time_limit.get().is_none()
            && self.distinct_tags.get().is_none();
        let mut filter = self.filter(filters);
        filter.sets.extend(sets);
        if let Some((start, end)) = self.discovery {
            filter.start = start;
            filter.end = end;
        }
        // Only the bare cardinality scan returns exactly the counted rows.
        // Filters make the count an estimate, and a full key finds one row.
        let rows = usize::try_from(self.table.rows).unwrap_or(usize::MAX);
        let rows = if cardinality_only {
            Precision::Exact(rows)
        } else if filter.key.is_some() {
            Precision::Inexact(rows.min(1))
        } else {
            Precision::Inexact(rows)
        };
        let metrics = ExecutionPlanMetricsSet::new();
        let name = |i: usize| self.table.schema.columns[i].name.as_str();
        let time = self.table.schema.time();
        let selected = time
            .filter(|_| filter.start != i64::MIN || filter.end != i64::MAX)
            .into_iter()
            .chain(filter.tags.keys().copied())
            .chain(filter.sets.iter().map(|s| s.0))
            .chain(filter.patterns.iter().map(|p| p.0))
            .map(name)
            .collect::<Vec<_>>();
        let selected = match filter.key {
            Some(_) => self.table.schema.primary.iter().map(|&i| name(i)).collect(),
            None => selected,
        };
        let mut label = format!("table={}", self.table.schema.name);
        if !selected.is_empty() {
            label += &format!(", selected_by=[{}]", selected.join(", "));
        }
        let part = ReadPartition {
            metrics: metrics.clone(),
            table: self.table.clone(),
            cols,
            schema: schema.clone(),
            filter,
            time_limit: self.time_limit.get().cloned(),
            distinct_tags: self.discovery.is_some()
                || (self.distinct_tags.get().is_some() && filters.is_empty()),
        };
        let scan = StreamingTableExec::try_new(
            schema,
            vec![Arc::new(part)],
            None,
            [],
            false,
            if filters.is_empty() { limit } else { None },
        )?;
        Ok(Arc::new(
            CountedScan::new(scan, rows).measured(label, metrics),
        ))
    }
}

/// A streaming scan that knows its number of rows. DataFusion needs the count
/// to load the smaller input of a join into memory, whatever the order in the
/// query. An exact count also lets it fold COUNT(*) without reading rows.
#[derive(Debug)]
pub(crate) struct CountedScan {
    scan: StreamingTableExec,
    rows: Precision<usize>,
    /// The table and the columns that select what to read, for EXPLAIN.
    label: String,
    metrics: ExecutionPlanMetricsSet,
}
impl CountedScan {
    pub(crate) fn new(scan: StreamingTableExec, rows: Precision<usize>) -> Self {
        Self {
            scan,
            rows,
            label: String::new(),
            metrics: Default::default(),
        }
    }
    /// Shows in EXPLAIN what the partitions of the scan record.
    pub(crate) fn measured(self, label: String, metrics: ExecutionPlanMetricsSet) -> Self {
        Self {
            label,
            metrics,
            ..self
        }
    }
    /// Shows the measurements of the scan below.
    pub(super) fn over(self, source: &dyn ExecutionPlan) -> Self {
        match source.downcast_ref::<Self>() {
            Some(s) => self.measured(s.label.clone(), s.metrics.clone()),
            None => self,
        }
    }
    /// The same rows from a rewritten scan.
    fn rewrap(&self, plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        match plan.downcast_ref::<StreamingTableExec>() {
            Some(scan) => Arc::new(
                Self::new(scan.clone(), self.rows)
                    .measured(self.label.clone(), self.metrics.clone()),
            ),
            None => plan,
        }
    }
}

impl DisplayAs for CountedScan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.scan.fmt_as(t, f)?;
        match t {
            DisplayFormatType::TreeRender => Ok(()),
            _ => {
                if !self.label.is_empty() {
                    write!(f, ", {}", self.label)?;
                }
                match self.rows {
                    Precision::Exact(n) => write!(f, ", rows={n}"),
                    Precision::Inexact(n) => write!(f, ", rows~{n}"),
                    Precision::Absent => Ok(()),
                }
            }
        }
    }
}

impl ExecutionPlan for CountedScan {
    fn name(&self) -> &'static str {
        "CountedScan"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.scan.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal("CountedScan is a leaf".into()));
        }
        Ok(self)
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.scan.apply_expressions(f)
    }
    fn fetch(&self) -> Option<usize> {
        self.scan.fetch()
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        self.scan.with_fetch(limit).map(|p| self.rewrap(p))
    }
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(self
            .scan
            .try_swapping_with_projection(projection)?
            .map(|p| self.rewrap(p)))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let partitions = self.properties().output_partitioning().partition_count();
        let rows = match args.partition() {
            Some(p) if p >= partitions => {
                return Err(DataFusionError::Internal("invalid scan partition".into()));
            }
            // The count covers all partitions together.
            Some(_) if partitions > 1 => Precision::Absent,
            _ => match (self.rows, self.fetch()) {
                (Precision::Exact(n), Some(limit)) => Precision::Exact(n.min(limit)),
                (Precision::Inexact(n), Some(limit)) => Precision::Inexact(n.min(limit)),
                (rows, _) => rows,
            },
        };
        Ok(Arc::new(
            Statistics::new_unknown(&self.schema()).with_num_rows(rows),
        ))
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.scan.execute(partition, ctx)
    }
}

#[derive(Clone, Debug)]
struct ReadPartition {
    metrics: ExecutionPlanMetricsSet,
    distinct_tags: bool,
    time_limit: Option<TimeLimit>,
    table: Table,
    cols: Vec<usize>,
    schema: SchemaRef,
    filter: Filter,
}

impl PartitionStream for ReadPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut stream = RecordBatchReceiverStream::builder(self.schema.clone(), 2);
        let tx = stream.tx();
        let Self {
            metrics,
            table,
            cols,
            schema,
            mut filter,
            time_limit,
            distinct_tags,
        } = self.clone();
        // The reader also waits for the steps above it, which is not its time.
        let time = MetricBuilder::new(&metrics).subset_time("read_time", 0);
        let count = MetricBuilder::new(&metrics).output_rows(0);
        // Tag discovery reads a directory instead of the imported files.
        let files = (!table.runs.is_empty() && !distinct_tags).then(|| {
            let read = MetricBuilder::new(&metrics).counter("imported_files_read", 0);
            let skipped = MetricBuilder::new(&metrics).gauge("imported_files_skipped", 0);
            skipped.set(table.runs.len());
            (read, skipped)
        });
        stream.spawn_blocking(move || {
            // The search for the time range and the read can open the same file.
            let mut seen = HashSet::new();
            let mut opened = |run: i64| {
                if let Some((read, skipped)) = &files
                    && seen.insert(run)
                {
                    read.add(1);
                    skipped.sub(1);
                }
            };
            let begun = Cell::new(Instant::now());
            let send = |batch: RecordBatch| {
                time.add_elapsed(begun.get());
                count.add(batch.num_rows());
                let open = tx.blocking_send(Ok(batch)).is_ok();
                begun.set(Instant::now());
                open
            };
            if let Some(hint) = time_limit {
                filter.tags.extend(hint.tags);
                table
                    .bound_time_scan(
                        &mut filter,
                        hint.rows,
                        hint.ascending,
                        || tx.is_closed(),
                        &mut opened,
                    )
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            }
            if !distinct_tags {
                table
                    .counted_batches(&filter, &cols, &mut opened, |batch| Ok(send(batch)))
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            }
            let emit = |rows: Vec<crate::value::Row>| {
                if tx.is_closed() {
                    return Ok(false);
                }
                let arrays = cols
                    .iter()
                    .enumerate()
                    .map(|(i, &source)| {
                        array(
                            table.schema.columns[source].kind,
                            rows.iter().map(|r| &r[i]),
                        )
                    })
                    .collect::<crate::error::Result<_>>()?;
                let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
                let batch = RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
                    .map_err(Error::internal)?;
                Ok(send(batch))
            };
            let done = if distinct_tags {
                table.visit_tags(&filter, &cols, emit)
            } else {
                table.visit_regular(&filter, &cols, emit)
            };
            time.add_elapsed(begun.get());
            done.map_err(|e| DataFusionError::External(Box::new(e)))
        });
        stream.build()
    }
}
