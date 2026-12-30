//! A measurement joined with a lookup table. InfluxQL, PromQL and SQL all read
//! it through the same provider, so each sees the lookup rows of its snapshot.
//!
//! Lookup rows are small and read first. Filters on their columns turn into the
//! set of matching source tags, which then narrows the time-series scan.
use super::provider::{CountedScan, Scan, Source};
use crate::{
    engine::Database,
    error::{Error, Result},
    schema::{Column, Mapping, Role, Schema, View},
    table::{Table, TagSet},
};
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array},
        compute::{concat_batches, filter_record_batch, take, take_record_batch},
        datatypes::{Schema as ArrowSchema, SchemaRef},
        row::{RowConverter, SortField},
    },
    catalog::{Session, TableProvider},
    common::{
        Column as Name, DFSchema, DataFusionError, HashMap, Result as DfResult,
        stats::Precision,
        tree_node::{Transformed, TreeNode},
    },
    execution::TaskContext,
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_plan::{
        ExecutionPlan, SendableRecordBatchStream, collect,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::StreamExt;
use std::{collections::BTreeSet, sync::Arc};

/// Rows of a lookup table that one query may load.
const MAX_LOOKUP: u64 = 1_000_000;

/// A measurement as its readers see it. `view` and `schema` describe the same
/// columns. Without a join those are the columns of the source table.
#[derive(Clone, Debug)]
pub struct Measurement {
    pub view: View,
    pub schema: Arc<Schema>,
    /// Column and value that select one measurement of a shared source.
    pub fixed: Option<(usize, String)>,
    /// Tags of a shared source, including those this measurement does not use.
    pub shared_tags: Vec<String>,
    source: Rows,
    join: Option<(Table, Vec<Origin>)>,
}
#[derive(Clone, Debug)]
enum Rows {
    Table(Table),
    Query(Arc<dyn TableProvider>),
}
#[derive(Clone, Copy, Debug, PartialEq)]
enum Origin {
    Source(usize),
    Lookup(usize),
}

impl Database {
    pub fn measurement(&self, v: &View) -> Result<Measurement> {
        let source = self.table(&v.table)?.clone();
        let Some(join) = &v.join else {
            return Ok(Measurement {
                view: v.clone(),
                schema: source.schema.clone(),
                fixed: None,
                shared_tags: vec![],
                source: Rows::Table(source),
                join: None,
            });
        };
        let lookup = self.table(&join.table)?.clone();
        let s = &source.schema;
        let mut columns = vec![Column::new("time", s.columns[v.time].kind, Role::Time)];
        let mut origins = vec![Origin::Source(v.time)];
        let mut map = |m: &Mapping, role, origin| {
            let from = match origin {
                Origin::Source(i) => &s.columns[i],
                Origin::Lookup(i) => &lookup.schema.columns[i],
            };
            let mut c = Column::new(m.alias.clone(), from.kind, role);
            c.nullable = matches!(origin, Origin::Lookup(_)) || from.nullable;
            columns.push(c);
            origins.push(origin);
            Mapping {
                idx: columns.len() - 1,
                alias: m.alias.clone(),
            }
        };
        let mut tags = vec![];
        for m in &v.source_tags(s) {
            tags.push(map(m, Role::Tag, Origin::Source(m.idx)));
        }
        for m in &join.tags {
            tags.push(map(m, Role::Tag, Origin::Lookup(m.idx)));
        }
        let mut fields = vec![];
        for m in &v.fields {
            fields.push(map(m, Role::Field, Origin::Source(m.idx)));
        }
        Ok(Measurement {
            view: View {
                time: 0,
                tags,
                fields,
                ..v.clone()
            },
            schema: Arc::new(Schema {
                id: v.id.clone(),
                name: v.name.clone(),
                series: false,
                columns,
                primary: vec![],
                revision: v.revision,
                extras: Default::default(),
            }),
            fixed: None,
            shared_tags: vec![],
            source: Rows::Table(source),
            join: Some((lookup, origins)),
        })
    }
    /// Measurements that exist only as a join, so SQL has no table for them.
    pub fn joined(&self) -> impl Iterator<Item = &View> {
        self.views.values().filter(|v| v.join.is_some())
    }
}

impl Measurement {
    /// One measurement of a shared table or, without one, of a stored query.
    pub(crate) fn shared(
        view: View,
        schema: Arc<Schema>,
        table: Option<Table>,
        provider: Option<Arc<dyn TableProvider>>,
        fixed: (usize, String),
        shared_tags: Vec<String>,
    ) -> Self {
        Self {
            view,
            schema,
            fixed: Some(fixed),
            shared_tags,
            source: match (table, provider) {
                (_, Some(p)) => Rows::Query(p),
                (Some(t), None) => Rows::Table(t),
                (None, None) => unreachable!("a shared measurement has a source"),
            },
            join: None,
        }
    }
    /// Rows of a query are not validated, so its tags can be empty.
    pub fn unchecked(&self) -> bool {
        matches!(self.source, Rows::Query(_))
    }
    pub fn provider(&self) -> Arc<dyn TableProvider> {
        match &self.source {
            Rows::Table(t) => self.build(t, Source::new(t)),
            Rows::Query(p) => p.clone(),
        }
    }
    /// Reads one point per series where possible. Only for lists of tag values
    /// and existence checks with conjunctive time bounds.
    pub fn discovery(&self, bounds: (i64, i64)) -> Arc<dyn TableProvider> {
        match &self.source {
            Rows::Table(t) if t.schema.series && self.by_tag(t) => {
                self.build(t, Source::discovery(t, bounds))
            }
            _ => self.provider(),
        }
    }
    fn by_tag(&self, source: &Table) -> bool {
        let role = |i: usize| source.schema.columns[i].role;
        self.view
            .join
            .iter()
            .flat_map(|j| &j.on)
            .all(|&(i, _)| role(i) == Role::Tag)
    }
    fn build(&self, table: &Table, source: Source) -> Arc<dyn TableProvider> {
        let (Some(join), Some((lookup, origins))) = (&self.view.join, &self.join) else {
            return Arc::new(source);
        };
        Arc::new(Joined {
            by_tag: self.by_tag(table),
            source,
            lookup: lookup.clone(),
            origins: origins.clone(),
            on: join.on.clone(),
            inner: join.inner,
            schema: Arc::new(ArrowSchema::new(
                self.schema
                    .columns
                    .iter()
                    .map(|c| crate::columnar::arrow_field(c, false))
                    .collect::<Vec<_>>(),
            )),
        })
    }
}

#[derive(Debug)]
pub(super) struct Joined {
    source: Source,
    lookup: Table,
    origins: Vec<Origin>,
    on: Vec<(usize, usize)>,
    inner: bool,
    by_tag: bool,
    schema: SchemaRef,
}
impl Joined {
    pub(super) fn source(&self) -> &Source {
        &self.source
    }
    /// The scan behind this provider if it keeps every source row, which lets
    /// the planner limit it by time.
    pub(super) fn all_rows(&self) -> Option<&Source> {
        (!self.inner).then_some(&self.source)
    }
    /// The scan behind this provider if tags alone determine the lookup row.
    pub(super) fn tag_rows(&self) -> Option<&Source> {
        self.by_tag.then_some(&self.source)
    }
    pub(super) fn source_column(&self, name: &str) -> Option<usize> {
        match self.origins[self.schema.index_of(name).ok()?] {
            Origin::Source(i) => Some(i),
            Origin::Lookup(_) => None,
        }
    }
    pub(super) fn lookup_column(&self, name: &str) -> bool {
        self.schema
            .index_of(name)
            .is_ok_and(|i| matches!(self.origins[i], Origin::Lookup(_)))
    }
    /// A filter in terms of the scan below, if it only reads source columns.
    pub(super) fn source_filter(&self, f: &Expr) -> DfResult<Option<Expr>> {
        for c in f.column_refs() {
            if self.lookup_column(&c.name) {
                return Ok(None);
            }
        }
        self.rename(f, |i| match self.origins[i] {
            Origin::Source(i) => self.source.table().schema.columns[i].name.clone(),
            Origin::Lookup(_) => unreachable!("checked above"),
        })
        .map(Some)
    }
    fn rename(&self, e: &Expr, to: impl Fn(usize) -> String) -> DfResult<Expr> {
        Ok(e.clone()
            .transform(|e| {
                Ok(match e {
                    Expr::Column(c) => {
                        let i = self.schema.index_of(&c.name)?;
                        Transformed::yes(Expr::Column(Name::from_name(to(i))))
                    }
                    e => Transformed::no(e),
                })
            })?
            .data)
    }
    /// Load the lookup rows, keyed by the joined source columns. A test that
    /// rejects a missing row also removes its rows here.
    async fn load(&self, state: &dyn Session, tests: &[Expr]) -> DfResult<Lookup> {
        let external = |e: Error| DataFusionError::External(Box::new(e));
        if self.lookup.rows > MAX_LOOKUP {
            return Err(external(Error::limit(
                "the lookup table of this measurement has more than 1000000 rows",
            )));
        }
        let mut needed: BTreeSet<_> = self.on.iter().map(|k| k.1).collect();
        needed.extend(self.origins.iter().filter_map(|o| match o {
            Origin::Lookup(i) => Some(*i),
            Origin::Source(_) => None,
        }));
        let needed: Vec<_> = needed.into_iter().collect();
        let plan = Source::new(&self.lookup).plan(needed.clone(), &[], Scan::default())?;
        let schema = plan.schema();
        let batches = collect(plan, state.task_ctx()).await?;
        let all = concat_batches(&schema, &batches)?;
        let position = |i: usize| needed.binary_search(&i).expect("loaded column");
        let mut keys = self
            .on
            .iter()
            .map(|k| all.column(position(k.1)).clone())
            .collect::<Vec<_>>();
        // One column per output column, so that a row index serves both.
        let mut fields = vec![];
        let mut values = vec![];
        let mut columns = vec![None; self.origins.len()];
        for (i, o) in self.origins.iter().enumerate() {
            if let Origin::Lookup(c) = o {
                columns[i] = Some(values.len());
                fields.push(self.schema.field(i).clone());
                values.push(without_empty(all.column(position(*c)))?);
            }
        }
        let schema = Arc::new(ArrowSchema::new(fields));
        let mut rows = RecordBatch::try_new_with_options(
            schema.clone(),
            values,
            &RecordBatchOptions::new().with_row_count(Some(all.num_rows())),
        )?;
        let mut required = self.inner;
        if !tests.is_empty() {
            let df = DFSchema::try_from(schema)?;
            let missing = null_row(&rows)?;
            for test in tests {
                let test = state.create_physical_expr(test.clone(), &df)?;
                if accepted(&*test, &missing)?.value(0) {
                    continue;
                }
                required = true;
                let keep = accepted(&*test, &rows)?;
                rows = filter_record_batch(&rows, &keep)?;
                for k in &mut keys {
                    *k = datafusion::arrow::compute::filter(k, &keep)?;
                }
            }
        }
        // Lookup rows without a filter cannot narrow the scan by much.
        let mut sets = vec![];
        if required {
            for (&(i, _), values) in self.on.iter().zip(&keys) {
                let c = &self.source.table().schema.columns[i];
                if c.role == Role::Tag
                    && let Some(values) = strings(values)
                {
                    sets.push((i, Arc::new(TagSet::new(values.iter().flatten()))));
                }
            }
        }
        Ok(Lookup {
            index: Index::new(&keys)?,
            rows,
            columns,
            required,
            sets,
        })
    }
}
fn strings(a: &ArrayRef) -> Option<&datafusion::arrow::array::StringArray> {
    a.as_any().downcast_ref()
}
fn null_row(rows: &RecordBatch) -> DfResult<RecordBatch> {
    let row = UInt32Array::from(vec![None::<u32>]);
    let values = rows
        .columns()
        .iter()
        .map(|c| Ok(take(c, &row, None)?))
        .collect::<DfResult<_>>()?;
    Ok(RecordBatch::try_new(rows.schema(), values)?)
}
/// An empty tag is the same as an absent one.
fn without_empty(a: &ArrayRef) -> DfResult<ArrayRef> {
    let text =
        strings(a).ok_or_else(|| DataFusionError::Internal("expected a text column".into()))?;
    Ok(Arc::new(
        text.iter()
            .map(|v| v.filter(|v| !v.is_empty()))
            .collect::<datafusion::arrow::array::StringArray>(),
    ))
}
fn accepted(
    test: &dyn datafusion::physical_plan::PhysicalExpr,
    rows: &RecordBatch,
) -> DfResult<BooleanArray> {
    let values = test.evaluate(rows)?.into_array(rows.num_rows())?;
    let values = values
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| DataFusionError::Internal("expected a predicate".into()))?;
    Ok(values.iter().map(|v| Some(v == Some(true))).collect())
}

/// Row numbers by key. A single text column is by far the most common key.
#[derive(Debug)]
enum Index {
    Text(HashMap<String, u32>),
    Rows(RowConverter, HashMap<Box<[u8]>, u32>),
}
impl Index {
    fn new(keys: &[ArrayRef]) -> DfResult<Self> {
        if let [key] = keys
            && let Some(key) = strings(key)
        {
            return Ok(Self::Text(
                key.iter()
                    .enumerate()
                    .filter_map(|(i, v)| Some((v?.to_owned(), i as u32)))
                    .collect(),
            ));
        }
        let types = keys
            .iter()
            .map(|k| SortField::new(k.data_type().clone()))
            .collect();
        let converter = RowConverter::new(types)?;
        let rows = converter.convert_columns(keys)?;
        let map = rows
            .iter()
            .enumerate()
            .map(|(i, r)| (r.as_ref().into(), i as u32))
            .collect();
        Ok(Self::Rows(converter, map))
    }
    fn find(&self, keys: &[ArrayRef]) -> DfResult<UInt32Array> {
        Ok(match self {
            Self::Text(map) => strings(&keys[0])
                .ok_or_else(|| DataFusionError::Internal("expected a text key".into()))?
                .iter()
                .map(|v| map.get(v?).copied())
                .collect(),
            // The index has no null keys, so a null never matches.
            Self::Rows(converter, map) => converter
                .convert_columns(keys)?
                .iter()
                .map(|r| map.get(r.as_ref()).copied())
                .collect(),
        })
    }
}
#[derive(Debug)]
struct Lookup {
    index: Index,
    rows: RecordBatch,
    /// Position in `rows` for each output column that comes from the lookup.
    columns: Vec<Option<usize>>,
    required: bool,
    sets: Vec<(usize, Arc<TagSet>)>,
}

/// Where an output column comes from in the source batch or the lookup rows.
#[derive(Clone, Copy, Debug)]
enum Pick {
    Source(usize),
    Lookup(usize),
}
#[derive(Debug)]
struct Join {
    source: Arc<dyn ExecutionPlan>,
    keys: Vec<usize>,
    lookup: Option<Lookup>,
    picks: Vec<Pick>,
    schema: SchemaRef,
}
impl Join {
    fn batch(&self, mut b: RecordBatch) -> DfResult<RecordBatch> {
        let mut found = None;
        if let Some(lookup) = &self.lookup {
            let keys = self
                .keys
                .iter()
                .map(|&i| b.column(i).clone())
                .collect::<Vec<_>>();
            let mut rows = lookup.index.find(&keys)?;
            if lookup.required && rows.null_count() > 0 {
                let kept: UInt32Array = (0..rows.len() as u32)
                    .filter(|&i| rows.is_valid(i as usize))
                    .collect::<Vec<_>>()
                    .into();
                b = take_record_batch(&b, &kept)?;
                rows = rows.iter().flatten().collect::<Vec<_>>().into();
            }
            found = Some((lookup, rows));
        }
        let columns = self
            .picks
            .iter()
            .map(|p| match (p, &found) {
                (Pick::Source(i), _) => Ok(b.column(*i).clone()),
                (Pick::Lookup(i), Some((l, rows))) => Ok(take(l.rows.column(*i), rows, None)?),
                _ => Err(DataFusionError::Internal("missing lookup rows".into())),
            })
            .collect::<DfResult<_>>()?;
        Ok(RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
        )?)
    }
}
#[derive(Debug)]
struct JoinPartition(Arc<Join>);
impl PartitionStream for JoinPartition {
    fn schema(&self) -> &SchemaRef {
        &self.0.schema
    }
    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let join = self.0.clone();
        let schema = join.schema.clone();
        match join.source.execute(0, ctx) {
            Ok(rows) => Box::pin(RecordBatchStreamAdapter::new(
                schema,
                rows.map(move |b| join.batch(b?)),
            )),
            Err(e) => Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter([Err(e)]),
            )),
        }
    }
}

#[async_trait::async_trait]
impl TableProvider for Joined {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::View
    }
    // DataFusion repeats every filter on the joined rows.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let out = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.origins.len()).collect());
        let mut below = vec![];
        let mut tests = vec![];
        for f in filters {
            let columns = f
                .column_refs()
                .into_iter()
                .map(|c| Ok(self.origins[self.schema.index_of(&c.name)?]))
                .collect::<DfResult<Vec<_>>>()?;
            if columns.is_empty() {
                continue;
            }
            if let Some(f) = self.source_filter(f)? {
                below.push(f);
            } else if columns.iter().all(|o| matches!(o, Origin::Lookup(_))) {
                tests.push(self.rename(f, |i| self.schema.field(i).name().clone())?);
            }
        }
        let used = self.inner
            || !tests.is_empty()
            || out
                .iter()
                .any(|&i| matches!(self.origins[i], Origin::Lookup(_)));
        let lookup = if used {
            Some(self.load(state, &tests).await?)
        } else {
            None
        };
        let mut needed: BTreeSet<_> = out
            .iter()
            .filter_map(|&i| match self.origins[i] {
                Origin::Source(i) => Some(i),
                Origin::Lookup(_) => None,
            })
            .collect();
        if used {
            needed.extend(self.on.iter().map(|k| k.0));
        }
        let needed: Vec<_> = needed.into_iter().collect();
        let scan = Scan {
            limit: limit.filter(|_| !self.inner && filters.is_empty()),
            sets: lookup.as_ref().map(|l| l.sets.clone()).unwrap_or_default(),
        };
        let source = self.source.plan(needed.clone(), &below, scan)?;
        if out.is_empty() && !used {
            // Keeps the row count of the snapshot for COUNT(*).
            return Ok(source);
        }
        let position = |i: usize| needed.binary_search(&i).expect("scanned column");
        let schema: SchemaRef = Arc::new(self.schema.project(&out)?);
        let picks = out
            .iter()
            .map(|&i| match self.origins[i] {
                Origin::Source(c) => Pick::Source(position(c)),
                Origin::Lookup(_) => Pick::Lookup(
                    lookup
                        .as_ref()
                        .and_then(|l| l.columns[i])
                        .expect("lookup column"),
                ),
            })
            .collect();
        let below = source.clone();
        // An inner join or a lookup filter can only remove rows.
        let rows = usize::try_from(self.source.table().rows).unwrap_or(usize::MAX);
        let join = Join {
            keys: match used {
                true => self.on.iter().map(|k| position(k.0)).collect(),
                false => vec![],
            },
            source,
            lookup,
            picks,
            schema: schema.clone(),
        };
        let scan = StreamingTableExec::try_new(
            schema,
            vec![Arc::new(JoinPartition(Arc::new(join)))],
            None,
            [],
            false,
            limit.filter(|_| filters.is_empty()),
        )?;
        Ok(Arc::new(
            CountedScan::new(scan, Precision::Inexact(rows)).over(&*below),
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        auth::Identity, config::Access, engine::State, error::Result, influx, ingest, sql::session,
        value::Value,
    };
    use parking_lot::Mutex;
    use serde_json::{Value as Json, json};
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    struct Lab(Mutex<State>);
    #[async_trait::async_trait]
    impl session::Backend for Lab {
        async fn read(&self) -> Result<Arc<State>> {
            Ok(Arc::new(self.0.lock().clone()))
        }
        async fn commit(&self, c: crate::engine::Command) -> Result<crate::engine::Applied> {
            let mut s = self.0.lock();
            let index = s.index + 1;
            s.apply(&c, index)
        }
    }
    impl Lab {
        async fn new() -> Self {
            let lab = Self(Mutex::new(State::initial("lab")));
            lab.write(
                "readings,tag=a value=1 0\nreadings,tag=a value=3 60\nreadings,tag=b value=10 0\nreadings,tag=c value=100 0",
            );
            lab.sql("CREATE TABLE sensors(name TEXT PRIMARY KEY, site TEXT, machine TEXT)")
                .await
                .unwrap();
            lab.sql("INSERT INTO sensors VALUES('a','Hall A','Press'),('b','Hall B','')")
                .await
                .unwrap();
            lab
        }
        fn write(&self, lines: &str) {
            let mut s = self.0.lock();
            let c = ingest::prepare(&s, "lab", lines, "s", 0).unwrap();
            let index = s.index + 1;
            s.apply(&c, index).unwrap();
        }
        async fn sql(&self, sql: &str) -> Result<Vec<Vec<Value>>> {
            let mut s = session::Session::new("lab", "test");
            Ok(s.simple(self, sql).await?.rows)
        }
        async fn text(&self, sql: &str) -> String {
            let rows = self.sql(sql).await.unwrap();
            rows.iter()
                .map(|r| {
                    r.iter()
                        .map(|v| match v {
                            Value::Text(s) => s.clone(),
                            Value::Null => "-".into(),
                            Value::Float(v) => v.to_string(),
                            Value::Int(v) => v.to_string(),
                            v => format!("{v:?}"),
                        })
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect::<Vec<_>>()
                .join("|")
        }
        async fn influx(&self, q: &str) -> Json {
            let s = self.0.lock().clone();
            let id = Identity {
                id: "test".into(),
                role: Access::Admin,
                databases: vec!["lab".into()],
            };
            let out = influx::execute(&s, &id, "lab", q, &CancellationToken::new())
                .await
                .unwrap();
            influx::response(out, Some(1_000_000_000))["results"][0]["series"].clone()
        }
    }
    const PLANT: &str = "CREATE MEASUREMENT plant ON readings LEFT JOIN sensors ON sensors.name = readings.tag TAGS (sensors.site, machine) FIELDS (value)";

    #[tokio::test]
    async fn every_reader_sees_current_lookup_tags() {
        let lab = Lab::new().await;
        lab.sql(PLANT).await.unwrap();
        assert_eq!(
            lab.text("SELECT tag, site, machine, value FROM plant ORDER BY tag, time")
                .await,
            "a Hall A Press 1|a Hall A Press 3|b Hall B - 10|c - - 100"
        );
        assert_eq!(lab.text("SELECT count(*) FROM plant").await, "4");
        // Conditions that accept an absent tag keep unmatched points.
        assert_eq!(
            lab.text("SELECT tag FROM plant WHERE site IS NULL").await,
            "c"
        );
        assert_eq!(
            lab.text("SELECT tag FROM plant WHERE site IS DISTINCT FROM 'Hall A' ORDER BY tag")
                .await,
            "b|c"
        );
        assert_eq!(
            lab.text("SELECT tag FROM plant WHERE site <> 'Hall A'")
                .await,
            "b"
        );
        assert_eq!(
            lab.text("SELECT tag FROM plant WHERE site='Hall B' OR value=100 ORDER BY tag")
                .await,
            "b|c"
        );
        assert_eq!(
            lab.text("SELECT DISTINCT site FROM plant ORDER BY site NULLS LAST")
                .await,
            "Hall A|Hall B|-"
        );
        assert_eq!(
            lab.text("SELECT value FROM plant WHERE tag='a' ORDER BY time DESC LIMIT 1")
                .await,
            "3"
        );
        assert_eq!(
            lab.influx("SELECT mean(value) FROM plant WHERE site='Hall A' GROUP BY machine")
                .await,
            json!([{"name":"plant","tags":{"machine":"Press"},"columns":["time","mean"],"values":[[0,2.0]]}])
        );
        assert_eq!(
            lab.influx("SHOW TAG KEYS FROM plant").await[0]["values"],
            json!([["machine"], ["site"], ["tag"]])
        );
        assert_eq!(
            lab.influx("SHOW TAG VALUES FROM plant WITH KEY = site")
                .await[0]["values"],
            json!([["site", "Hall A"], ["site", "Hall B"]])
        );
        assert_eq!(
            lab.influx("SHOW TAG VALUES FROM plant WITH KEY = tag WHERE site='Hall B'")
                .await[0]["values"],
            json!([["tag", "b"]])
        );
        lab.sql("UPDATE sensors SET site='Hall C' WHERE name='a'")
            .await
            .unwrap();
        lab.sql("INSERT INTO sensors VALUES('c','Hall C',NULL)")
            .await
            .unwrap();
        assert_eq!(
            lab.text("SELECT sum(value) FROM plant WHERE site='Hall C'")
                .await,
            "104"
        );
        assert_eq!(
            lab.text("SELECT table_type FROM information_schema.tables WHERE table_name='plant'")
                .await,
            "VIEW"
        );
        assert_eq!(
            lab.text("SELECT column_name FROM information_schema.columns WHERE table_name='plant' ORDER BY ordinal_position").await,
            "time|tag|site|machine|value"
        );
        assert_eq!(
            lab.text("SELECT relkind FROM pg_class WHERE relname='plant'")
                .await,
            "v"
        );
    }

    #[tokio::test]
    async fn inner_join_hides_unmatched_points() {
        let lab = Lab::new().await;
        lab.sql(&PLANT.replace("LEFT ", "")).await.unwrap();
        assert_eq!(lab.text("SELECT count(*) FROM plant").await, "3");
        assert_eq!(
            lab.text("SELECT tag FROM plant ORDER BY tag, time LIMIT 9")
                .await,
            "a|a|b"
        );
        lab.sql("DELETE FROM sensors").await.unwrap();
        assert_eq!(lab.text("SELECT count(*) FROM plant").await, "0");
        assert_eq!(
            lab.influx("SHOW TAG VALUES FROM plant WITH KEY = tag")
                .await,
            Json::Null
        );
    }

    #[tokio::test]
    async fn new_source_tags_keep_series_apart() {
        let lab = Lab::new().await;
        lab.sql(PLANT).await.unwrap();
        // The same tag and time in two series, one of which has a tag that is
        // already the name of a lookup column.
        lab.write("readings,tag=a,site=raw value=7 0");
        assert_eq!(
            lab.text("SELECT readings_site, site, value FROM plant WHERE tag='a' ORDER BY value")
                .await,
            "- Hall A 1|- Hall A 3|raw Hall A 7"
        );
    }

    #[tokio::test]
    async fn relational_sources_join_on_several_columns() {
        let lab = Lab::new().await;
        lab.sql("CREATE TABLE log(line INTEGER, unit TEXT, at TIMESTAMPTZ, v DOUBLE PRECISION, PRIMARY KEY(line,unit,at))").await.unwrap();
        lab.sql("CREATE TABLE units(line INTEGER, unit TEXT, label TEXT, PRIMARY KEY(line,unit))")
            .await
            .unwrap();
        lab.sql("CREATE TABLE lines(line INTEGER PRIMARY KEY, label TEXT)")
            .await
            .unwrap();
        // Time and tags do not identify a row without the line.
        let create = "CREATE MEASUREMENT m ON log LEFT JOIN units ON log.line=units.line AND units.unit=log.unit TIME at TAGS(log.unit, label) FIELDS(v)";
        assert_eq!(lab.sql(create).await.unwrap_err().code, "22023");
        lab.sql("CREATE TABLE log2(line INTEGER, unit TEXT, at TIMESTAMPTZ, v DOUBLE PRECISION, PRIMARY KEY(unit,at))").await.unwrap();
        lab.sql("INSERT INTO log2 VALUES(1,'x','2025-01-01T00:00:00Z',5),(NULL,'y','2025-01-01T00:00:00Z',6),(2,'z','2025-01-01T00:00:00Z',7)").await.unwrap();
        lab.sql("INSERT INTO units VALUES(1,'x','first'),(2,'x','other')")
            .await
            .unwrap();
        lab.sql(&create.replace("log ", "log2 ").replace("log.", "log2."))
            .await
            .unwrap();
        assert_eq!(
            lab.text("SELECT unit, label, v FROM m ORDER BY unit").await,
            "x first 5|y - 6|z - 7"
        );
        assert_eq!(lab.text("SELECT v FROM m WHERE label='first'").await, "5");
    }

    #[tokio::test]
    async fn definitions_are_checked_and_protected() {
        let lab = Lab::new().await;
        lab.sql("CREATE TABLE pairs(a TEXT, b TEXT, x TEXT, n INTEGER, PRIMARY KEY(a,b))")
            .await
            .unwrap();
        for (sql, code) in [
            (PLANT.replace("sensors.name", "sensors.site"), "22023"),
            (PLANT.replace("readings.tag", "readings.value"), "22023"),
            (PLANT.replace("sensors.site, machine", "tag"), "22023"),
            (PLANT.replace("machine", "machine AS tag"), "22023"),
            (PLANT.replace("machine", "machine AS value"), "22023"),
            (PLANT.replace("machine", "machine AS time"), "22023"),
            (PLANT.replace("machine", "missing"), "42703"),
            (PLANT.replace("plant", "sensors"), "42P07"),
            (PLANT.replace("plant", "readings"), "42P07"),
            (PLANT.replace("(value)", "(site)"), "0A000"),
            ("CREATE MEASUREMENT p ON readings JOIN pairs ON a=tag TAGS(x) FIELDS(value)".into(), "22023"),
            ("CREATE MEASUREMENT p ON readings JOIN pairs ON a=tag AND b=tag TAGS(n) FIELDS(value)".into(), "22023"),
            ("CREATE MEASUREMENT p ON sensors JOIN readings ON tag=name TAGS(machine) FIELDS(site)".into(), "42601"),
        ] {
            let e = lab.sql(&sql).await.unwrap_err();
            assert_eq!(e.code, code, "{sql}: {}", e.message);
        }
        lab.sql(PLANT).await.unwrap();
        for table in ["sensors", "readings"] {
            assert_eq!(
                lab.sql(&format!("DROP TABLE {table}"))
                    .await
                    .unwrap_err()
                    .code,
                "2BP01"
            );
        }
        assert_eq!(
            lab.sql("CREATE TABLE plant(id TEXT PRIMARY KEY)")
                .await
                .unwrap_err()
                .code,
            "42P07"
        );
        assert!(lab.sql("INSERT INTO plant(value) VALUES(1)").await.is_err());
        {
            let s = lab.0.lock();
            assert!(ingest::prepare(&s, "lab", "plant value=1 0", "s", 0).is_err());
        }
        // The stored form survives a round trip, and stays as it was without a join.
        let view = lab.0.lock().database("lab").unwrap().views["plant"].clone();
        let bytes = rmp_serde::to_vec(&view).unwrap();
        assert_eq!(bytes[0], 0x99);
        assert_eq!(
            rmp_serde::from_slice::<crate::schema::View>(&bytes).unwrap(),
            view
        );
        let plain = lab.0.lock().database("lab").unwrap().views["readings"].clone();
        let bytes = rmp_serde::to_vec(&plain).unwrap();
        assert_eq!(bytes[0], 0x98);
        assert_eq!(
            rmp_serde::from_slice::<crate::schema::View>(&bytes).unwrap(),
            plain
        );
        lab.sql("DROP MEASUREMENT plant").await.unwrap();
        lab.sql("DROP TABLE sensors").await.unwrap();
    }
}
