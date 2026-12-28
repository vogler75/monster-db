//! Virtual typed sample relations. Each branch projects an existing provider
//! using validated column names. UNION ALL preserves duplicate occurrences.
//! Predicates on time and tags reach normal DataFusion/Parquet scans.
use super::{
    edits::{BindInput, Registry},
    *,
};
use crate::{
    influx::names::Target,
    sql::query::{self, df_error},
    value::timestamp,
};
use datafusion::{
    catalog::{TableProvider, view::ViewTable},
    execution::context::SessionContext,
    logical_expr::{LogicalPlan, logical_plan::Union},
};
use serde_json::{Value as J, json};
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum Match {
    Exact(String),
    Absent,
    Any,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceRef {
    pub id: String,
    pub name: String,
    pub query: bool,
    pub physical: String,
    pub field: String,
    pub column: String,
    pub time: String,
    pub kind: Kind,
    pub tags: BTreeMap<String, Match>,
    pub fields: BTreeMap<String, String>,
}
pub fn kind(name: &str) -> Result<Kind> {
    let k = Kind::from_name(name)?;
    if k.document() || k == Kind::Time {
        return Err(Error::invalid("use a scalar field for signals"));
    }
    Ok(k)
}
pub fn relation(kind: Kind) -> String {
    let suffix = match kind {
        Kind::F64 => "f64",
        Kind::F32 => "f32",
        Kind::I64 => "i64",
        Kind::I32 => "i32",
        Kind::U64 => "u64",
        Kind::Text => "text",
        Kind::Bool => "bool",
        Kind::Decimal(p, s) => return format!("signal_samples_decimal_{p}_{s}"),
        _ => unreachable!(),
    };
    format!("signal_samples_{suffix}")
}
pub fn table_kind(name: &str) -> Option<Kind> {
    let s = name.strip_prefix("signal_samples_")?;
    Some(match s {
        "f64" => Kind::F64,
        "f32" => Kind::F32,
        "i64" => Kind::I64,
        "i32" => Kind::I32,
        "u64" => Kind::U64,
        "text" => Kind::Text,
        "bool" => Kind::Bool,
        _ => {
            let (p, r) = s.strip_prefix("decimal_")?.split_once('_')?;
            kind(&format!("decimal({p},{r})")).ok()?
        }
    })
}
pub fn columns(k: Kind) -> Vec<Column> {
    [
        ("time", Kind::Time),
        ("signal_id", Kind::Text),
        ("device_id", Kind::Text),
        ("series_key", Kind::Text),
        ("unit", Kind::Text),
        ("value", k),
    ]
    .iter()
    .map(|(n, k)| Column::new(*n, *k, Role::Attribute))
    .collect()
}

pub struct Source {
    pub name: String,
    pub id: String,
    pub physical: String,
    pub query: bool,
    pub time: String,
    pub tags: BTreeMap<String, String>,
    pub fields: BTreeMap<String, (String, Kind)>,
}
impl Source {
    /// An Influx query may read nested SQL views. Mapping signal samples
    /// back into that same virtual provider would make planning recursive.
    /// Walk catalog dependencies only, before building any provider.
    pub fn check_independent(&self, db: &Database) -> Result<()> {
        if !self.query {
            return Ok(());
        }
        let Target::Query(query) = &db.influx[&self.name].target else {
            return Err(Error::conflict());
        };
        let mut todo: Vec<_> = query.relations.iter().map(String::as_str).collect();
        let mut seen = BTreeSet::new();
        while let Some(name) = todo.pop() {
            if !seen.insert(name) {
                continue;
            }
            if name
                .strip_prefix("__mdb_relation:")
                .and_then(table_kind)
                .is_some()
            {
                return Err(Error::new(
                    "42P17",
                    "cannot bind a measurement derived from graph sample relations",
                ));
            }
            if let Some(view) = db.sql_views.get(name) {
                todo.extend(view.relations.iter().map(|r| r.name.as_str()));
            }
        }
        Ok(())
    }
    pub fn resolve(db: &Database, name: &str, query: bool) -> Result<Self> {
        if query {
            let n = db.influx.get(name).ok_or_else(|| Error::missing(name))?;
            let Target::Query(q) = &n.target else {
                return Err(Error::invalid("expected Influx query"));
            };
            let tags = q
                .columns
                .iter()
                .filter(|c| c.role == Role::Tag)
                .map(|c| (c.name.clone(), c.name.clone()))
                .collect();
            let fields = q
                .columns
                .iter()
                .filter(|c| c.role == Role::Field)
                .map(|c| (c.name.clone(), (c.name.clone(), c.kind)))
                .collect();
            return Ok(Self {
                name: name.into(),
                id: n.id.clone(),
                physical: n.id.clone(),
                query: true,
                time: "time".into(),
                tags,
                fields,
            });
        }
        let v = db.views.get(name).ok_or_else(|| Error::missing(name))?;
        let m = db.measurement(v)?;
        let col = |i: usize| m.schema.columns[i].name.clone();
        let tags = m
            .view
            .tags
            .iter()
            .map(|c| (c.alias.clone(), col(c.idx)))
            .collect();
        let fields = m
            .view
            .fields
            .iter()
            .map(|c| (c.alias.clone(), (col(c.idx), m.schema.columns[c.idx].kind)))
            .collect();
        Ok(Self {
            name: name.into(),
            physical: m.schema.id.clone(),
            id: if v.read_only {
                v.id.clone()
            } else {
                m.schema.id.clone()
            },
            query: false,
            time: col(m.view.time),
            tags,
            fields,
        })
    }
    pub fn describe(&self) -> J {
        json!({"id":self.id,"name":self.name,"quotedName":ident(&self.name),
            "sourceKind":if self.query{"INFLUX_DATABASE"}else{"MEASUREMENT"},
            "tags":self.tags.keys().collect::<Vec<_>>(),
            "fields":self.fields.iter().map(|(k,(_,ty))|json!({"name":k,"valueType":ty.api()})).collect::<Vec<_>>()})
    }
}

impl SourceRef {
    pub fn bind(db: &Database, raw: &BindInput) -> Result<Self> {
        let mut fixed = None;
        let (source, query) = match raw.source_kind.as_deref().unwrap_or("MEASUREMENT") {
            "MEASUREMENT" | "TIME_SERIES" => (&raw.source, false),
            "INFLUX_DATABASE" => {
                let target = &db
                    .influx
                    .get(&raw.source)
                    .ok_or_else(|| Error::missing(&raw.source))?
                    .target;
                let m = raw
                    .measurement
                    .as_ref()
                    .ok_or_else(|| Error::invalid("select an Influx measurement"))?;
                match target {
                    Target::Database => (m, false),
                    Target::Table(t) => {
                        fixed = Some(m);
                        (t, false)
                    }
                    Target::Query(_) => {
                        fixed = Some(m);
                        (&raw.source, true)
                    }
                }
            }
            _ => return Err(Error::invalid("unknown signal sourceKind")),
        };
        let s = Source::resolve(db, source, query)?;
        s.check_independent(db)?;
        if let Some(id) = &raw.source_id
            && id != &s.id
            && !db.influx.get(&raw.source).is_some_and(|n| n.id == *id)
            && !db.views.get(source).is_some_and(|v| v.id == *id)
        {
            return Err(Error::conflict());
        }
        let (column, kind) = s
            .fields
            .get(&raw.field)
            .ok_or_else(|| Error::column(&raw.field))?;
        if kind.document() || *kind == Kind::Time {
            return Err(Error::invalid("expected a scalar measurement field"));
        }
        let mut tags = BTreeMap::new();
        if let Some(m) = fixed {
            if !s.tags.contains_key("measurement") {
                return Err(Error::column("measurement"));
            }
            tags.insert("measurement".into(), Match::Exact(m.clone()));
        }
        for t in &raw.tags {
            if !s.tags.contains_key(&t.name) {
                return Err(Error::invalid(format!("unknown tag {}", t.name)));
            }
            let choice = match (t.mode.as_deref().unwrap_or("EXACT"), &t.value) {
                ("EXACT", Some(v)) if !v.is_empty() => Match::Exact(v.clone()),
                ("ABSENT", None) => Match::Absent,
                ("ANY", None) if raw.allow_fanout == Some(true) => Match::Any,
                _ => {
                    return Err(Error::invalid(
                        "choose an exact nonempty tag, ABSENT or ANY with allowFanout",
                    ));
                }
            };
            if tags.insert(t.name.clone(), choice).is_some() {
                return Err(Error::invalid("repeated tag selector"));
            }
        }
        if tags.len() != s.tags.len() {
            return Err(Error::invalid(
                "select every tag explicitly, including ANY for occurrence",
            ));
        }
        Ok(Self {
            id: s.id,
            name: s.name,
            physical: s.physical,
            query: s.query,
            field: raw.field.clone(),
            column: column.clone(),
            kind: *kind,
            time: s.time,
            tags,
            fields: s.tags,
        })
    }
    pub fn verify(&self, db: &Database) -> Result<()> {
        let s = Source::resolve(db, &self.name, self.query)?;
        s.check_independent(db)?;
        if s.id != self.id
            || s.physical != self.physical
            || s.time != self.time
            || s.tags != self.fields
            || s.fields.get(&self.field) != Some(&(self.column.clone(), self.kind))
        {
            return Err(Error::invalid(format!(
                "stale binding to {}, review field and tag roles",
                self.name
            )));
        }
        Ok(())
    }
    pub fn overlaps(&self, other: &Self) -> bool {
        if self.physical != other.physical || self.column != other.column || self.time != other.time
        {
            return false;
        }
        // Direct measurements may rename both the field and the tag
        // columns. Compare physical coordinates after alias resolution.
        let a = self.coordinates();
        let b = other.coordinates();
        a.iter().all(|(column, choice)| {
            b.get(column)
                .is_none_or(|v| choice == v || **choice == Match::Any || **v == Match::Any)
        })
    }
    pub(super) fn coordinates(&self) -> BTreeMap<&str, &Match> {
        self.tags
            .iter()
            .map(|(alias, v)| (self.fields[alias].as_str(), v))
            .collect()
    }
    pub fn describe(&self) -> J {
        json!({"source":self.name,"sourceId":self.id,"sourceKind":if self.query{"INFLUX_DATABASE"}else{"MEASUREMENT"},"quotedName":ident(&self.name),"field":self.field,
            "valueType":self.kind.api(),"tags":self.tags.iter().map(|(n,v)|match v{
                Match::Exact(s)=>json!({"name":n,"mode":"EXACT","value":s}),
                Match::Any=>json!({"name":n,"mode":"ANY"}),
                Match::Absent=>json!({"name":n,"mode":"ABSENT"}),
            }).collect::<Vec<_>>()})
    }
    async fn provider(&self, db: &Database) -> Result<Arc<dyn TableProvider>> {
        if self.query {
            let Target::Query(q) = &db.influx[&self.name].target else {
                return Err(Error::conflict());
            };
            Box::pin(query::stored(db, q)).await
        } else {
            Ok(db.measurement(&db.views[&self.name])?.provider())
        }
    }
    // Generate a bounded sample check only. Discovery never runs it.
    pub fn preview(&self, db: &Database, at: i64) -> Result<J> {
        let from = if self.query {
            let Target::Query(q) = &db.influx[&self.name].target else {
                return Err(Error::conflict());
            };
            format!("({}) AS source", q.sql.trim().trim_end_matches(';'))
        } else {
            let v = &db.views[&self.name];
            ident(if v.join.is_some() {
                &self.name
            } else {
                &v.table
            })
        };
        let day = 86_400_000_000_000;
        let lo = at.div_euclid(day).saturating_mul(day);
        let hi = lo.saturating_add(day);
        let time = ident(&self.time);
        let col = ident(&self.column);
        let predicate = self.conditions().join(" AND ");
        let sql = format!(
            "SELECT {time} AS time, {col} AS value FROM {from} WHERE {time} >= $1 AND {time} < $2 AND {predicate} ORDER BY {time} DESC LIMIT 10"
        );
        Ok(
            json!({"kind":"PREVIEW","valueType":self.kind.api(),"statement":sql,"parameters":[{"name":"$1","dataType":"TIMESTAMP_NS","value":timestamp(lo)},{"name":"$2","dataType":"TIMESTAMP_NS","value":timestamp(hi)}]}),
        )
    }
    fn conditions(&self) -> Vec<String> {
        let mut terms = vec![
            format!("{} IS NOT NULL", ident(&self.column)),
            format!("{} IS NOT NULL", ident(&self.time)),
        ];
        for (tag, choice) in &self.tags {
            let column = ident(&self.fields[tag]);
            match choice {
                Match::Any => (),
                Match::Absent => terms.push(format!("({column} IS NULL OR {column} = '')")),
                Match::Exact(s) => terms.push(format!("{column} = {}", literal(s))),
            }
        }
        terms
    }
    fn exact_key(&self) -> String {
        let mut key = self.physical.clone();
        for choice in self.coordinates().values() {
            if let Match::Exact(value) = choice {
                key.push_str(&format!("|{}:{value}", value.len()));
            }
        }
        key
    }
    fn key(&self) -> String {
        // Exact selectors already determine the complete tag tuple. Avoid
        // allocating and encoding the same series ID once per input sample.
        if self.tags.values().all(|v| matches!(v, Match::Exact(_))) {
            return literal(&self.exact_key());
        }
        let mut parts = vec![literal(&self.physical)];
        // Length prefixes distinguish empty, absent and embedded separators.
        for col in self.coordinates().keys() {
            let c = format!("d.{}", ident(col));
            parts.push(format!(
                "COALESCE('|' || CAST(octet_length({c}) AS TEXT) || ':' || {c}, '|-')"
            ))
        }
        parts.join(" || ")
    }
}

/// Group only scans with the same expression for every non-key tag and
/// identical pushed-down time bounds. An exact coordinate can then be joined
/// to the authorized channel map while an absent one stays a row predicate.
/// Keeping the source ID in the key preserves the semantics of lookup views.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum TagMode {
    Key,
    Absent,
    Any,
}
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ScanKey<'a> {
    source: &'a str,
    column: &'a str,
    time: &'a str,
    valid: topology::Window,
    tags: Vec<(&'a str, &'a str, TagMode)>,
}
impl<'a> ScanKey<'a> {
    fn new(s: &'a SourceRef, valid: topology::Window) -> Self {
        let tags = s
            .tags
            .iter()
            .map(|(name, m)| {
                let mode = match m {
                    Match::Exact(_) => TagMode::Key,
                    Match::Absent => TagMode::Absent,
                    Match::Any => TagMode::Any,
                };
                (name.as_str(), s.fields[name].as_str(), mode)
            })
            .collect();
        Self {
            source: &s.id,
            column: &s.column,
            time: &s.time,
            valid,
            tags,
        }
    }

    // Each table-per-sensor input usually contributes one exact binding.
    // Build these branches as flat, typed DataFusion plans. This avoids
    // parsing and recursively planning a long chain of UNION ALL clauses.
    async fn exact_plan(
        &self,
        b: &edits::Binding,
        registry: &Registry,
        ctx: &SessionContext,
        name: &str,
    ) -> Result<LogicalPlan> {
        use datafusion::{
            common::{Column as Name, ScalarValue},
            logical_expr::{Expr, lit},
        };
        let col = |key: &str| Expr::Column(Name::from_name(key));
        let at = |t| {
            lit(ScalarValue::TimestampNanosecond(
                Some(t),
                Some("UTC".into()),
            ))
        };
        let mut filter = col(self.column)
            .is_not_null()
            .and(col(self.time).is_not_null());
        if self.valid.lo != i64::MIN {
            filter = filter.and(col(self.time).gt_eq(at(self.valid.lo)));
        }
        if self.valid.hi != i64::MAX {
            filter = filter.and(col(self.time).lt(at(self.valid.hi)));
        }
        for (alias, column, _) in &self.tags {
            let Match::Exact(tag) = &b.source.tags[*alias] else {
                return Err(Error::internal("inconsistent channel coordinate"));
            };
            filter = filter.and(col(column).eq(lit(tag.clone())));
        }
        let s = &registry.signals[&b.signal_id];
        let projection = vec![
            col(self.time).alias("time"),
            lit(s.id.clone()).alias("signal_id"),
            lit(ScalarValue::Utf8(b.device_id.clone())).alias("device_id"),
            lit(b.source.exact_key()).alias("series_key"),
            lit(s.unit.clone()).alias("unit"),
            col(self.column).alias("value"),
        ];
        let df = ctx.table(name).await.map_err(df_error)?;
        let plan = df
            .filter(filter)
            .and_then(|df| df.select(projection))
            .map_err(df_error)?;
        Ok(plan.into_unoptimized_plan())
    }

    fn branch(
        &self,
        group: &[&edits::Binding],
        registry: &Registry,
        ctx: &SessionContext,
        name: &str,
        number: usize,
    ) -> Result<String> {
        let first = group[0];
        let time = ident(self.time);
        let value = ident(self.column);
        let mut terms = vec![];
        if self.valid.lo != i64::MIN {
            terms.push(format!(
                "d.{time} >= TIMESTAMPTZ '{}'",
                timestamp(self.valid.lo)
            ))
        }
        if self.valid.hi != i64::MAX {
            terms.push(format!(
                "d.{time} < TIMESTAMPTZ '{}'",
                timestamp(self.valid.hi)
            ))
        }
        if group.len() == 1 {
            let signal = &registry.signals[&first.signal_id];
            terms.extend(first.source.conditions());
            let sid = literal(&signal.id);
            let owner = first
                .device_id
                .as_deref()
                .map(literal)
                .unwrap_or_else(|| "NULL".into());
            let unit = literal(&signal.unit);
            let key = first.source.key();
            let filter = terms.join(" AND ");
            return Ok(format!(
                "SELECT d.{time} AS time, {sid} AS signal_id, \
                CAST({owner} AS TEXT) AS device_id, {key} AS series_key, \
                {unit} AS unit, d.{value} AS value FROM {name} d WHERE {filter}"
            ));
        }

        // IN lists permit native tag pruning. The hash join rechecks the
        // complete tuple. Independent filters alone would admit combinations
        // that are not in the selection, e.g. (site=B,meter=A1).
        let keys = self
            .tags
            .iter()
            .filter(|(_, _, m)| *m == TagMode::Key)
            .collect::<Vec<_>>();
        let mut predicates = Vec::new();
        terms.push(format!("d.{value} IS NOT NULL"));
        terms.push(format!("d.{time} IS NOT NULL"));
        for (_, col, mode) in &self.tags {
            if *mode == TagMode::Absent {
                let col = ident(col);
                terms.push(format!("(d.{col} IS NULL OR d.{col} = '')"))
            }
        }
        let mut columns = ["sid", "owner", "units", "series"]
            .map(|n| Column::new(n, Kind::Text, Role::Attribute))
            .to_vec();
        let mut rows = Vec::with_capacity(group.len());
        let exact = self.tags.len() == keys.len();
        for b in group {
            let s = &registry.signals[&b.signal_id];
            let mut row = vec![
                Value::Text(s.id.clone()),
                b.device_id.clone().map(Value::Text).unwrap_or(Value::Null),
                Value::Text(s.unit.clone()),
                if exact {
                    Value::Text(b.source.exact_key())
                } else {
                    Value::Null
                },
            ];
            for (key, _, _) in &keys {
                let Match::Exact(v) = &b.source.tags[*key] else {
                    return Err(Error::internal("inconsistent channel scan key"));
                };
                row.push(Value::Text(v.clone()));
            }
            rows.push(row);
        }
        for (i, (_, col, _)) in keys.iter().enumerate() {
            let col = ident(col);
            columns.push(Column::new(format!("tag{i}"), Kind::Text, Role::Attribute));
            let values = rows
                .iter()
                .filter_map(|row| row[4 + i].text())
                .collect::<BTreeSet<_>>();
            let list = values
                .into_iter()
                .map(literal)
                .collect::<Vec<_>>()
                .join(", ");
            terms.push(format!("d.{col} IN ({list})"));
            predicates.push(format!("d.{col} = m.tag{i}"));
        }
        if predicates.is_empty() {
            return Err(Error::invalid("overlapping unkeyed channel bindings"));
        }
        let mapping = format!("channels{number}");
        ctx.register_table(&*mapping, super::sql::memory(&columns, &rows)?)
            .map_err(df_error)?;
        let key = if exact {
            "m.series".to_owned()
        } else {
            first.source.key()
        };
        let join = predicates.join(" AND ");
        let filter = terms.join(" AND ");
        Ok(format!(
            "SELECT d.{time} AS time, m.sid AS signal_id, m.owner AS device_id, \
            {key} AS series_key, m.units AS unit, d.{value} AS value \
            FROM {name} d JOIN {mapping} m ON {join} WHERE {filter}"
        ))
    }
}

/// A table with no matching bindings is empty, with the same typed schema.
/// No native provider is scanned while binding or describing a statement.
pub async fn provider(
    db: &Database,
    registry: &Registry,
    k: Kind,
    selected: Option<&optimize::Intervals>,
    metrics: &mut Vec<String>,
) -> Result<Arc<dyn TableProvider>> {
    let ctx = SessionContext::clone(&query::empty_context()?);
    let mut groups = BTreeMap::<ScanKey<'_>, Vec<_>>::new();
    let mut count = 0;
    let mut checked = BTreeSet::new();
    for b in registry.bindings.values() {
        if b.source.kind != k {
            continue;
        }
        // Restrict each scan by its exact source and covering time range.
        // The membership semi-join still checks every interval and gap.
        let mut valid = b.valid;
        if let Some(selected) = selected {
            let Some(windows) = selected.get(&b.signal_id) else {
                continue;
            };
            let mut active = windows.iter().filter_map(|w| w.intersect(b.valid));
            let Some(first) = active.next() else { continue };
            valid = first;
            if let Some(last) = active.next_back() {
                valid.hi = last.hi
            }
        }
        if count >= 1024 {
            return Err(Error::limit(
                "narrow selection to at most 1024 signal bindings",
            ));
        }
        if checked.insert(&b.signal_id) {
            let ranges = selected
                .and_then(|m| m.get(&b.signal_id))
                .map(Vec::as_slice)
                .unwrap_or(&[topology::Window::ALWAYS]);
            registry.validate_during(db, &b.signal_id, ranges)?;
        }
        groups
            .entry(ScanKey::new(&b.source, valid))
            .or_default()
            .push(b);
        count += 1;
    }
    let mut scans = BTreeMap::new();
    let mut plans = Vec::with_capacity(groups.len());
    let columns = columns(k);
    for (key, group) in groups {
        let s = &group[0].source;
        let name = if let Some(name) = scans.get(&s.id) {
            name
        } else {
            let name = format!("source{}", scans.len());
            ctx.register_table(&*name, s.provider(db).await?)
                .map_err(df_error)?;
            scans.entry(s.id.clone()).or_insert(name)
        };
        let plan = if group.len() == 1 && key.tags.iter().all(|t| t.2 == TagMode::Key) {
            key.exact_plan(group[0], registry, &ctx, name).await?
        } else {
            let sql = key.branch(&group, registry, &ctx, name, plans.len())?;
            query::plan_text(&ctx, &sql).await?.0
        };
        plans.push(Arc::new(query::typed(plan, &columns)?));
    }
    metrics.push(format!(
        "GraphSources: type={}, candidate_bindings={count}, sample_sources={}, scan_groups={}, scan_skipped={}",
        k.api(),
        scans.len(),
        plans.len(),
        plans.is_empty()
    ));
    let plan = match plans.len() {
        0 => return super::sql::memory(&columns, &[]),
        1 => Arc::unwrap_or_clone(plans.pop().unwrap()),
        _ => LogicalPlan::Union(Union::try_new(plans).map_err(df_error)?),
    };
    Ok(Arc::new(ViewTable::new(plan, None)))
}
