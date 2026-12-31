//! InfluxDB v1 compatibility. Queries and schema discovery use one pinned
//! read index and the same column roles as SQL, including relational views.
mod aggregate;
mod fusion;
pub mod names;
mod parser;
pub mod shared;

use crate::{
    auth::Identity,
    engine::{Database, State},
    error::{Error, Result},
    schema::View,
    sql::Measurement,
    value::{self, Field, Kind, Output, Row, Value},
};
use aggregate::bucket;
use names::Target;
use parser::{Action, Fill, Function as F, Item, Name, Predicate, Query};

use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};
use tokio_util::sync::CancellationToken;

pub type Tags = BTreeMap<String, String>;
#[derive(Debug)]
pub struct Series {
    pub name: String,
    pub tags: Tags,
    pub data: Output,
}
impl Series {
    fn new(name: &str, fields: &[(&str, Kind)], rows: Vec<Row>) -> Self {
        Self {
            name: name.to_owned(),
            tags: Tags::new(),
            data: Output::select(
                fields.iter().map(|(n, k)| Field::new(*n, *k)).collect(),
                rows,
            ),
        }
    }
    pub fn json(&self, precision: Option<i64>) -> Json {
        let rows = self
            .data
            .rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Null => Json::Null,
                        Value::Int(i) => json!(i),
                        Value::Uint(i) => json!(i),
                        Value::Float(x) if x.is_finite() => json!(x),
                        Value::Bool(b) => json!(b),
                        Value::Time(t) => {
                            if let Some(unit) = precision {
                                json!(t / unit)
                            } else {
                                json!(value::timestamp(*t))
                            }
                        }
                        Value::Decimal(s) => serde_json::from_str(s).unwrap_or(Json::Null),
                        _ => json!(v.to_string()),
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let mut result = json!({"name":self.name,"columns":self.data.fields.iter().map(|f|&f.name).collect::<Vec<_>>(),"values":rows});
        if !self.tags.is_empty() {
            result["tags"] = json!(self.tags)
        }
        result
    }
}

fn field_type(kind: Kind) -> &'static str {
    match kind {
        Kind::I32 | Kind::I64 => "integer",
        Kind::U64 => "unsigned",
        Kind::Bool => "boolean",
        Kind::F32 | Kind::F64 | Kind::Decimal(..) => "float",
        _ => "string",
    }
}

#[derive(Default)]
struct Group {
    points: Vec<Row>,
    buckets: BTreeMap<i64, Row>,
}
struct Budget<'a> {
    bytes: usize,
    cancel: &'a CancellationToken,
}
impl Budget<'_> {
    fn spend(&mut self, n: usize) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(Error::new("57014", "query cancelled"));
        }
        self.bytes = self.bytes.checked_sub(n).ok_or_else(|| {
            Error::limit("InfluxQL memory limit reached, reduce the range or increase the interval")
        })?;
        Ok(())
    }
}
const MAX_ROWS: usize = 250_000;
const MAX_GROUPS: usize = 50_000;

async fn select(
    q: &Query,
    items: &[Item],
    mut source: Measurement,
    now: i64,
    budget: &mut Budget<'_>,
) -> Result<Vec<Series>> {
    shared::settle(q, items, &mut source, now, budget).await?;
    let source = &source;
    let view = &source.view;
    let (cols, outputs) = aggregate::columns(source, items)?;
    let math = outputs
        .iter()
        .any(|o| !matches!(o.calc, aggregate::Calc::Input(_)));
    let raw = cols[0].func == F::Raw;
    if q.window.is_some() && raw {
        return Err(Error::invalid("GROUP BY time requires an aggregate"));
    }
    let mut group_cols = BTreeMap::new();
    for g in &q.group {
        if let Name::Literal(n) = g
            && !view.tags.iter().any(|m| &m.alias == n)
            && !source.shared_tags.contains(n)
        {
            return Err(Error::invalid(format!("not a tag: {n}")));
        }
        for m in view.tags.iter().filter(|m| g.matches(&m.alias)) {
            group_cols.insert(m.alias.clone(), m.idx);
        }
    }
    let bounds = fusion::bounds(q, now);
    let groups = fusion::select(q, source, &cols, &group_cols, bounds, budget).await?;
    let mut count: usize = groups.values().map(|g| g.buckets.len()).sum();
    let fields = std::iter::once(Field::new("time", Kind::Time))
        .chain(outputs.iter().map(|o| o.field.clone()))
        .collect::<Vec<_>>();
    let mut result = vec![];
    for (tags, mut g) in groups
        .into_iter()
        .skip(q.series_offset)
        .take(q.series_limit)
    {
        if !raw {
            if let Some(w) = q.window
                && !matches!(q.fill, Fill::None)
            {
                let mut ts = if bounds.0 == i64::MIN {
                    *g.buckets.first_key_value().unwrap().0
                } else {
                    bucket(bounds.0, w)?
                };
                let end = bucket(bounds.1, w)?;
                while ts <= end {
                    if let std::collections::btree_map::Entry::Vacant(e) = g.buckets.entry(ts) {
                        count += 1;
                        if count > MAX_ROWS {
                            return Err(Error::limit("too many time windows"));
                        }
                        budget.spend(96 + cols.len() * 48)?;
                        e.insert(vec![]);
                    }
                    let Some(next) = ts.checked_add(w.0) else {
                        break;
                    };
                    ts = next;
                }
            }
            for (ts, mut values) in g.buckets {
                if values.is_empty() {
                    values.resize(cols.len(), Value::Null);
                }
                values.insert(0, Value::Time(ts));
                g.points.push(values);
            }
            aggregate::fill(&mut g.points, &q.fill, &cols)
        }
        if !raw && q.descending {
            g.points.reverse()
        }
        let mut rows = g
            .points
            .into_iter()
            .skip(q.offset)
            .take(q.limit)
            .collect::<Vec<_>>();
        if math {
            // Gap filling comes first, so a fill value is part of the math.
            for row in &mut rows {
                budget.spend(outputs.len() * std::mem::size_of::<Value>())?;
                let mut values = Vec::with_capacity(outputs.len() + 1);
                values.push(row[0].clone());
                for o in &outputs {
                    values.push(o.calc.eval(row)?);
                }
                *row = values;
            }
        }
        if !rows.is_empty() {
            result.push(Series {
                name: view.name.clone(),
                tags,
                data: Output::select(fields.clone(), rows),
            })
        }
    }
    Ok(result)
}
fn tag_predicate(p: &Predicate, v: &View) -> bool {
    match p {
        Predicate::And(xs) => xs.iter().all(|x| tag_predicate(x, v)),
        Predicate::Or(_) => false,
        Predicate::Compare(col, op, Value::Time(_)) => {
            v.lookup(col).ok() == Some(v.time)
                && matches!(op.as_str(), "=" | "<" | ">" | "<=" | ">=")
        }
        Predicate::Compare(col, ..) | Predicate::Match(col, ..) => {
            v.tags.iter().any(|m| m.alias == *col)
        }
    }
}
async fn plan(
    q: &Query,
    name: &str,
    (db, target): (&Database, &Target),
    now: i64,
    budget: &mut Budget<'_>,
) -> Result<Vec<Series>> {
    use Kind::Text;
    let mut out = vec![];
    let mut names = vec![];
    let take = |rows: Vec<Row>| {
        rows.into_iter()
            .skip(q.offset)
            .take(q.limit)
            .collect::<Vec<Row>>()
    };
    // Schema discovery uses alphabetical key order, including for a
    // measurement mapped from a SQL table whose declaration order differs.
    let keys = |mut rows: Vec<Row>| {
        rows.sort_by(|a, b| match (&a[0], &b[0]) {
            (Value::Text(a), Value::Text(b)) => a.cmp(b),
            _ => std::cmp::Ordering::Equal,
        });
        take(rows)
    };
    if matches!(q.action, Action::Retention) {
        return Ok(vec![Series::new(
            name,
            &[
                ("name", Text),
                ("duration", Text),
                ("shardGroupDuration", Text),
                ("replicaN", Kind::I64),
                ("default", Kind::Bool),
            ],
            vec![vec![
                Value::Text("autogen".into()),
                Value::Text("0s".into()),
                Value::Text("24h0m0s".into()),
                Value::Int(1),
                Value::Bool(true),
            ]],
        )]);
    }
    let sources = if *target == Target::Database {
        db.views
            .iter()
            .filter(|(name, _)| q.sources.is_empty() || q.sources.iter().any(|m| m.matches(name)))
            .map(|(_, v)| db.measurement(v))
            .collect::<Result<Vec<_>>>()?
    } else {
        shared::measurements(q, db, target, now, budget).await?
    };
    for m in &sources {
        let v = &m.view;
        let name = &v.name;
        let kinds = &m.schema.columns;
        let series = match &q.action {
            Action::Measurements => {
                if !matches!(&q.predicate,Predicate::And(xs) if xs.is_empty())
                    && !fusion::exists(q, m, budget).await?
                {
                    continue;
                }
                names.push(vec![Value::Text(name.clone())]);
                continue;
            }
            Action::TagKeys => Series::new(
                name,
                &[("tagKey", Text)],
                keys(
                    v.tags
                        .iter()
                        .map(|m| vec![Value::Text(m.alias.clone())])
                        .collect(),
                ),
            ),
            Action::FieldKeys => Series::new(
                name,
                &[("fieldKey", Text), ("fieldType", Text)],
                keys(
                    v.fields
                        .iter()
                        .map(|m| {
                            vec![
                                Value::Text(m.alias.clone()),
                                Value::Text(field_type(kinds[m.idx].kind).to_owned()),
                            ]
                        })
                        .collect(),
                ),
            ),
            Action::TagValues(keys) => Series::new(
                name,
                &[("key", Text), ("value", Text)],
                take(fusion::tag_values(q, m, keys, budget).await?),
            ),
            Action::Select(items) => {
                out.extend(select(q, items, m.clone(), now, budget).await?);
                continue;
            }
            _ => return Err(Error::syntax("invalid query")),
        };
        if !series.data.rows.is_empty() {
            out.push(series)
        }
    }
    let names = take(names);
    if !names.is_empty() {
        out.push(Series::new("measurements", &[("name", Text)], names))
    }
    Ok(out)
}

/// Find what a name points to. Permissions always refer to the MonsterDB
/// database, and an unknown name looks like a forbidden one.
pub fn resolve<'a>(
    state: &'a State,
    identity: &Identity,
    name: &str,
) -> Result<(&'a Database, &'a Target)> {
    let found = state.influx(name);
    let real = found.as_ref().map_or(name, |(db, _)| &db.name);
    if !identity.visible(real) {
        return Err(Error::forbidden());
    }
    found
}
/// Reject batches before doing any work for a single-statement client.
pub(crate) fn check_single(sql: &str) -> Result<()> {
    if parser::parse(sql, value::now())?.len() != 1 {
        return Err(Error::invalid("expected one InfluxQL statement"));
    }
    Ok(())
}
pub async fn execute(
    state: &State,
    identity: &Identity,
    default: &str,
    sql: &str,
    cancel: &CancellationToken,
) -> Result<Vec<Vec<Series>>> {
    let now = value::now();
    let queries = parser::parse(sql, now)?;
    let mut budget = Budget {
        bytes: 64 << 20,
        cancel,
    };
    if !identity.can_read() {
        return Err(Error::forbidden());
    }
    let mut results = vec![];
    for q in &queries {
        let series = if matches!(q.action, Action::Databases) {
            vec![Series::new(
                "databases",
                &[("name", Kind::Text)],
                state
                    .databases
                    .values()
                    .filter(|d| identity.visible(&d.name))
                    .flat_map(|d| d.influx.keys().chain([&d.name]))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(|k| vec![Value::Text(k.clone())])
                    .collect(),
            )]
        } else {
            let name = q.database.as_deref().unwrap_or(default);
            let source = resolve(state, identity, name)?;
            identity.check(&source.0.name)?;
            if name != default && !default.is_empty() {
                return Err(Error::invalid("conflicting database name"));
            }
            plan(q, name, source, now, &mut budget).await?
        };
        results.push(series)
    }
    Ok(results)
}
pub fn response(results: Vec<Vec<Series>>, epoch: Option<i64>) -> Json {
    let mut arr = vec![];
    for (i, s) in results.into_iter().enumerate() {
        let mut result = json!({"statement_id":i});
        if !s.is_empty() {
            result["series"] = Json::Array(s.iter().map(|v| v.json(epoch)).collect())
        }
        arr.push(result)
    }
    json!({"results":arr})
}

pub fn flatten(mut results: Vec<Vec<Series>>, limit: usize) -> Result<Output> {
    if results.len() != 1 {
        return Err(Error::invalid("expected one InfluxQL statement"));
    }
    let data = results.pop().unwrap();
    let mut keys = BTreeSet::new();
    for s in &data {
        keys.extend(s.tags.keys().cloned())
    }
    let mut fields = data
        .first()
        .map_or_else(Vec::new, |s| s.data.fields.clone());
    let columns = fields.len();
    let many = data
        .first()
        .is_some_and(|s| data.iter().any(|other| other.name != s.name));
    if many {
        fields.push(Field::new("_measurement", Kind::Text))
    }
    fields.extend(keys.iter().map(|k| Field::new(k.clone(), Kind::Text)));
    let mut out = Output::select(fields, vec![]);
    for s in data {
        if s.data.fields.len() != columns
            || s.data
                .fields
                .iter()
                .zip(&out.fields)
                .any(|(a, b)| a.name != b.name || a.kind != b.kind)
        {
            return Err(Error::invalid("incompatible measurement columns"));
        }
        for mut r in s.data.rows {
            if out.rows.len() == limit {
                out.truncated = true;
                return Ok(out);
            }
            if many {
                r.push(Value::Text(s.name.clone()))
            }
            r.extend(
                keys.iter()
                    .map(|k| s.tags.get(k).cloned().map_or(Value::Null, Value::Text)),
            );
            out.rows.push(r)
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::Access, ingest};
    async fn run(s: &State, q: &str) -> Result<Json> {
        let id = Identity {
            id: "test".into(),
            role: Access::Reader,
            databases: vec!["lab".into()],
        };
        Ok(response(
            execute(s, &id, "lab", q, &CancellationToken::new()).await?,
            Some(1_000_000),
        ))
    }
    #[tokio::test]
    async fn datafusion_selectors_filters_and_types() -> Result<()> {
        let mut s = State::initial("lab");
        let points = "demo,unit=a n=5i,f=3.0,flag=true 10\ndemo,unit=a n=1i,f=5.0 20\ndemo,unit=a n=1i,flag=false 30\ndemo,unit=b n=8i 20";
        s.apply(&ingest::prepare(&s, "lab", points, "s", 0)?, 1)?;
        for (q, want) in [
            ("SELECT min(n) FROM demo", json!([[20000, 1]])),
            ("SELECT max(n) FROM demo", json!([[20000, 8]])),
            ("SELECT first(n) FROM demo", json!([[10000, 5]])),
            ("SELECT last(f) FROM demo", json!([[20000, 5.0]])),
            (
                "SELECT first(flag),last(flag),sum(n),spread(n),stddev(f),count(f) FROM demo WHERE unit='a'",
                json!([[0, true, false, 7, 4.0, 2f64.sqrt(), 2]]),
            ),
            (
                "SELECT n FROM demo WHERE (unit='a' AND n>2) OR unit =~ /^b$/ ORDER BY time DESC LIMIT 1",
                json!([[20000, 8]]),
            ),
            (
                "SELECT mean(f) FROM demo WHERE time>=10s AND time<40s GROUP BY time(10s,5s) fill(previous) ORDER BY time DESC LIMIT 2",
                json!([[35000, 5.0], [25000, 5.0]]),
            ),
            (
                "SHOW TAG VALUES FROM demo WITH KEY = unit WHERE n>6",
                json!([["unit", "b"]]),
            ),
        ] {
            let r = run(&s, q).await?;
            assert_eq!(r["results"][0]["series"][0]["values"], want, "{q}");
        }
        let empty = run(&s, "SELECT count(n) FROM demo WHERE unit='missing'").await?;
        assert!(empty["results"][0]["series"].is_null());
        Ok(())
    }
    #[tokio::test]
    async fn math() -> Result<()> {
        let mut s = State::initial("lab");
        let points = "demo,unit=a n=5i,f=3.0,u=7u,flag=true 10\ndemo,unit=a n=2i,u=0u 20\ndemo,unit=b n=9223372036854775807i,f=0.0 40";
        s.apply(&ingest::prepare(&s, "lab", points, "s", 0)?, 1)?;
        for (q, columns, want) in [
            (
                "SELECT \"f\"  *-1 FROM demo WHERE time < 30s",
                json!(["time", "f"]),
                json!([[10000, -3.0]]),
            ),
            (
                "SELECT n * -1, n / 2, n % 3, -u, n + f, f / 0, n % 0, f % 0 FROM demo WHERE time < 30s",
                json!(["time", "n", "n_1", "n_2", "u", "n_f", "f", "n_3", "f_1"]),
                json!([
                    [10000, -5, 2.5, 2, -7, 8.0, 0.0, 0, null],
                    [20000, -2, 1.0, 2, 0, null, null, 0, null]
                ]),
            ),
            (
                "SELECT unit, (n + 1) * 2 AS x FROM demo WHERE time < 30s ORDER BY time DESC LIMIT 1",
                json!(["time", "unit", "x"]),
                json!([[20000, "a", 6]]),
            ),
            (
                "SELECT last(n) * -1 FROM demo WHERE unit='a'",
                json!(["time", "last"]),
                json!([[20000, -2]]),
            ),
            (
                "SELECT max(n) - min(n), max(n) - max(n), sum(n) / count(n), count(flag) * 2, max(n) FROM demo WHERE unit='a'",
                json!(["time", "max_min", "max_max", "sum_count", "count", "max"]),
                json!([[0, 3, 0, 3.5, 2, 5]]),
            ),
            (
                "SELECT last(n), last(n) * 2 FROM demo WHERE unit='a'",
                json!(["time", "last", "last_1"]),
                json!([[0, 2, 4]]),
            ),
            (
                "SELECT mean(f) * 2 FROM demo WHERE time>=10s AND time<30s GROUP BY time(10s) fill(1)",
                json!(["time", "mean"]),
                json!([[10000, 6.0], [20000, 2.0]]),
            ),
            (
                "SELECT mean(f) * 2 FROM demo WHERE time>=10s AND time<30s GROUP BY time(10s) fill(null)",
                json!(["time", "mean"]),
                json!([[10000, 6.0], [20000, null]]),
            ),
            (
                "SELECT mean(n) * 2 FROM demo WHERE time>=10s AND time<40s GROUP BY time(10s) fill(previous)",
                json!(["time", "mean"]),
                json!([[10000, 10.0], [20000, 4.0], [30000, 4.0]]),
            ),
            (
                "SELECT mean(n) * 2 FROM demo WHERE time>=10s AND time<40s GROUP BY time(10s) fill(none)",
                json!(["time", "mean"]),
                json!([[10000, 10.0], [20000, 4.0]]),
            ),
        ] {
            let r = run(&s, q).await?;
            let series = &r["results"][0]["series"][0];
            assert_eq!(series["columns"], columns, "{q}");
            assert_eq!(series["values"], want, "{q}");
        }
        let grouped = run(&s, "SELECT max(f) + 1 FROM demo GROUP BY unit").await?;
        let series = &grouped["results"][0]["series"];
        assert_eq!(series[0]["values"], json!([[10000, 4.0]]));
        assert_eq!(series[1]["values"], json!([[40000, 1.0]]));
        for (q, want) in [
            ("SELECT n * 2 FROM demo", "outside supported range"),
            ("SELECT flag * 2 FROM demo", "expected numeric field flag"),
            ("SELECT unit * 2 FROM demo", "expected numeric field unit"),
            ("SELECT missing * 2 FROM demo", "missing"),
            ("SELECT 1 + 1 FROM demo", "needs a field"),
            ("SELECT n * mean(n) FROM demo", "mixing columns"),
        ] {
            let e = run(&s, q).await.unwrap_err().to_string();
            assert!(e.contains(want), "{q}: {e}");
        }
        Ok(())
    }
    #[tokio::test]
    async fn grafana_and_discovery() -> Result<()> {
        let mut s = State::initial("lab");
        s.apply(
            &ingest::prepare(
                &s,
                "lab",
                include_str!("../../tests/cluster/fixtures/readings.lp"),
                "s",
                0,
            )?,
            1,
        )?;
        let q = r#"SELECT mean("temperature") AS "avg_c" FROM "lab"."autogen"."readings" WHERE "machine" =~ /^(M7|M8)$/ AND time >= 1735689600000ms AND time < 1735689720000ms GROUP BY time(1m), "machine" fill(null)"#;
        let temp = tempfile::tempdir().unwrap();
        let persisted = s.checkpoint(temp.path(), true)?.1.load(temp.path())?;
        for s in [&s, &persisted] {
            let combined=run(s,"SELECT count(temperature),mean(temperature),min(temperature),max(temperature),sum(temperature),stddev(temperature),spread(temperature) FROM readings GROUP BY time(5m),machine fill(none)").await?;
            assert_eq!(
                combined["results"][0]["series"][0]["values"],
                json!([[1735689600000i64, 3, 22.0, 20.0, 24.0, 66.0, 2.0, 4.0]])
            );
            let r = run(s, q).await?;
            let series = &r["results"][0]["series"];
            assert_eq!(series[0]["tags"]["machine"], "M7");
            assert_eq!(
                series[0]["values"],
                json!([[1735689600000i64, 21.0], [1735689660000i64, 24.0]])
            );
            assert_eq!(
                series[1]["values"],
                json!([[1735689600000i64, 30.0], [1735689660000i64, null]])
            );
            let r = run(
                s,
                r#"SHOW MEASUREMENTS; SHOW TAG KEYS FROM "readings"; SHOW TAG VALUES FROM "readings" WITH KEY = "machine" WHERE "machine" =~ /^M7$/; SHOW FIELD KEYS FROM "readings"; SHOW RETENTION POLICIES ON "lab"; SHOW DATABASES"#,
            ).await?;
            let vals = |i: usize| r["results"][i]["series"][0]["values"].clone();
            assert_eq!(vals(0), json!([["readings"]]));
            assert_eq!(vals(1), json!([["machine"]]));
            assert_eq!(vals(2), json!([["machine", "M7"]]));
            assert_eq!(vals(3).as_array().unwrap().len(), 2);
            assert_eq!(vals(4)[0][0], "autogen");
            assert_eq!(vals(5), json!([["lab"]]));
            let last = run(s, "SELECT last(temperature) FROM readings GROUP BY machine").await?;
            assert_eq!(
                last["results"][0]["series"][0]["values"],
                json!([[1735689660000i64, 24.0]])
            );
            assert_eq!(
                run(s, "SHOW TAG KEYS ON secret").await.unwrap_err().code,
                "42501"
            );
        }
        Ok(())
    }
}
