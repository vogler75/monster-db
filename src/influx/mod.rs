//! InfluxDB v1 compatibility. Queries and schema discovery use one pinned
//! read index and the same column roles as SQL, including relational views.
mod aggregate;
mod parser;
mod scan;

use crate::{
    auth::Identity,
    engine::{Database, State},
    error::{Error, Result},
    schema::View,
    table::Table,
    value::{self, Field, Kind, Output, Row, Value},
};
use aggregate::{Accumulator, bucket};
use parser::{Action, Fill, Function as F, Item, Name, Predicate, Query};
use scan::Scan;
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
                        Value::Float(x) => json!(x),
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
    buckets: BTreeMap<i64, Vec<Accumulator>>,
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

fn select(
    q: &Query,
    items: &[Item],
    view: &View,
    t: &Table,
    now: i64,
    budget: &mut Budget<'_>,
) -> Result<Vec<Series>> {
    let mut scan = Scan::new(view, &q.predicate)?;
    let cols = aggregate::columns(&mut scan, t, items)?;
    let raw = cols[0].func == F::Raw;
    if q.window.is_some() {
        if raw {
            return Err(Error::invalid("GROUP BY time requires an aggregate"));
        }
        if scan.filter.end == i64::MAX {
            scan.filter.end = now
        }
    }
    let mut group_cols = BTreeMap::new();
    for g in &q.group {
        if let Name::Literal(n) = g
            && !view.tags.iter().any(|m| &m.alias == n)
        {
            return Err(Error::invalid(format!("not a tag: {n}")));
        }
        for m in view.tags.iter().filter(|m| g.matches(&m.alias)) {
            group_cols.insert(m.alias.clone(), scan.add(m.idx));
        }
    }
    let mut groups = BTreeMap::<Tags, Group>::new();
    let mut count = 0usize;
    t.visit(&scan.filter, &scan.cols, |rows| {
        budget.spend(0)?;
        for r in rows {
            if !scan.accept(&r) || cols.iter().all(|c| r[c.col] == Value::Null) {
                continue;
            }
            let Value::Time(time) = r[0] else { continue };
            let tags = group_cols
                .iter()
                .filter_map(|(k, &i)| Some((k.clone(), r[i].text()?.to_owned())))
                .collect::<Tags>();
            if !groups.contains_key(&tags) {
                if groups.len() >= MAX_GROUPS {
                    return Err(Error::limit("too many series"));
                }
                budget.spend(
                    256 + tags
                        .iter()
                        .map(|(k, v)| k.len() + v.len() + 64)
                        .sum::<usize>(),
                )?;
            }
            let g = groups.entry(tags).or_default();
            if raw {
                budget.spend(64 + cols.iter().map(|c| r[c.col].bytes()).sum::<usize>())?;
                g.points.push(
                    std::iter::once(r[0].clone())
                        .chain(cols.iter().map(|c| r[c.col].clone()))
                        .collect(),
                );
                count += 1;
            } else {
                let ts = if let Some(w) = q.window {
                    bucket(time, w)?
                } else {
                    0
                };
                let entry = g.buckets.entry(ts);
                if matches!(entry, std::collections::btree_map::Entry::Vacant(_)) {
                    budget.spend(128 + cols.len() * std::mem::size_of::<Accumulator>())?;
                    count += 1;
                }
                let acc = entry.or_insert_with(|| vec![Accumulator::default(); cols.len()]);
                for (a, c) in acc.iter_mut().zip(&cols) {
                    a.push(c.func, &r[c.col], time)
                }
            }
            if count > MAX_ROWS {
                return Err(Error::limit("too many matching points or time buckets"));
            }
        }
        Ok(true)
    })?;
    let fields = std::iter::once(Field::new("time", Kind::Time))
        .chain(cols.iter().map(|c| c.field.clone()))
        .collect::<Vec<_>>();
    let mut result = vec![];
    for (tags, mut g) in groups
        .into_iter()
        .skip(q.series_offset)
        .take(q.series_limit)
    {
        if raw {
            g.points
                .sort_by_key(|r| if let Value::Time(t) = r[0] { t } else { 0 })
        } else {
            if let Some(w) = q.window
                && !matches!(q.fill, Fill::None)
            {
                let mut ts = if scan.filter.start == i64::MIN {
                    *g.buckets.first_key_value().unwrap().0
                } else {
                    bucket(scan.filter.start, w)?
                };
                let end = bucket(scan.filter.end, w)?;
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
            for (mut ts, a) in g.buckets {
                if q.window.is_none() {
                    if cols.len() == 1
                        && matches!(cols[0].func, F::Min | F::Max | F::First | F::Last)
                    {
                        ts = a[0].time
                    } else if scan.filter.start != i64::MIN {
                        ts = scan.filter.start
                    }
                }
                let mut row = vec![Value::Time(ts)];
                if a.is_empty() {
                    row.resize(cols.len() + 1, Value::Null)
                } else {
                    for (c, a) in cols.iter().zip(a) {
                        let v = a.finish(c)?;
                        budget.spend(v.bytes())?;
                        row.push(v);
                    }
                }
                g.points.push(row)
            }
            aggregate::fill(&mut g.points, &q.fill, &cols)
        }
        if q.descending {
            g.points.reverse()
        }
        let rows = g
            .points
            .into_iter()
            .skip(q.offset)
            .take(q.limit)
            .collect::<Vec<_>>();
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
fn tag_values(
    q: &Query,
    v: &View,
    t: &Table,
    keys: &Name,
    budget: &mut Budget<'_>,
) -> Result<Vec<Row>> {
    let mut scan = Scan::new(v, &q.predicate)?;
    let selected = v
        .tags
        .iter()
        .filter(|m| keys.matches(&m.alias))
        .map(|m| (&m.alias, scan.add(m.idx)))
        .collect::<Vec<_>>();
    if selected.is_empty() {
        return Ok(vec![]);
    }
    let mut values = BTreeSet::new();
    let collect = |rows: Vec<Row>| {
        budget.spend(0)?;
        for row in rows.iter().filter(|r| scan.accept(r)) {
            for &(alias, i) in &selected {
                if let Some(value) = row[i].text()
                    && values.insert((alias, value.to_owned()))
                {
                    budget.spend(128 + alias.len() + value.len())?;
                    if values.len() > MAX_ROWS {
                        return Err(Error::limit("too many tag values"));
                    }
                }
            }
        }
        Ok(true)
    };
    if !v.read_only && tag_predicate(&q.predicate, v) {
        t.visit_tags(&scan.filter, &scan.cols, collect)?;
    } else {
        t.visit(&scan.filter, &scan.cols, collect)?;
    }
    Ok(values
        .into_iter()
        .map(|(k, v)| vec![Value::Text(k.clone()), Value::Text(v)])
        .collect())
}

fn plan(q: &Query, db: &Database, now: i64, budget: &mut Budget<'_>) -> Result<Vec<Series>> {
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
            &db.name,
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
    for (name, v) in &db.views {
        if !q.sources.is_empty() && !q.sources.iter().any(|m| m.matches(name)) {
            continue;
        }
        let t = db.table(&v.table)?;
        let series = match &q.action {
            Action::Measurements => {
                if !matches!(&q.predicate,Predicate::And(xs) if xs.is_empty()) {
                    let s = Scan::new(v, &q.predicate)?;
                    let mut any = false;
                    t.visit(&s.filter, &s.cols, |r| {
                        budget.spend(0)?;
                        any = r.iter().any(|r| s.accept(r));
                        Ok(!any)
                    })?;
                    if !any {
                        continue;
                    }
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
                                Value::Text(field_type(t.schema.columns[m.idx].kind).to_owned()),
                            ]
                        })
                        .collect(),
                ),
            ),
            Action::TagValues(keys) => Series::new(
                name,
                &[("key", Text), ("value", Text)],
                take(tag_values(q, v, t, keys, budget)?),
            ),
            Action::Select(items) => {
                out.extend(select(q, items, v, t, now, budget)?);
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

pub fn execute(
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
                    .keys()
                    .filter(|k| identity.visible(k))
                    .map(|k| vec![Value::Text(k.clone())])
                    .collect(),
            )]
        } else {
            let db = q.database.as_deref().unwrap_or(default);
            identity.check(db)?;
            if db != default && !default.is_empty() {
                return Err(Error::invalid("conflicting database name"));
            }
            let db = state.database(db)?;
            plan(q, db, now, &mut budget)?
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
    fn run(s: &State, q: &str) -> Result<Json> {
        let id = Identity {
            id: "test".into(),
            role: Access::Reader,
            databases: vec!["lab".into()],
        };
        Ok(response(
            execute(s, &id, "lab", q, &CancellationToken::new())?,
            Some(1_000_000),
        ))
    }
    #[test]
    fn grafana_and_discovery() -> Result<()> {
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
            let r = run(s, q)?;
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
            )?;
            let vals = |i: usize| r["results"][i]["series"][0]["values"].clone();
            assert_eq!(vals(0), json!([["readings"]]));
            assert_eq!(vals(1), json!([["machine"]]));
            assert_eq!(vals(2), json!([["machine", "M7"]]));
            assert_eq!(vals(3).as_array().unwrap().len(), 2);
            assert_eq!(vals(4)[0][0], "autogen");
            assert_eq!(vals(5), json!([["lab"]]));
            let last = run(s, "SELECT last(temperature) FROM readings GROUP BY machine")?;
            assert_eq!(
                last["results"][0]["series"][0]["values"],
                json!([[1735689660000i64, 24.0]])
            );
            assert_eq!(run(s, "SHOW TAG KEYS ON secret").unwrap_err().code, "42501");
        }
        Ok(())
    }
}
