//! Translate InfluxQL to DataFusion expressions over the pinned SQL provider.
//! Only gap filling and per-series response shaping happen after execution.
use super::{names::Class, *};
use crate::sql::{
    provider::Source,
    query::{df_error, empty_context},
};
use datafusion::{
    common::{Column, ScalarValue},
    functions::{
        core::expr_fn::{coalesce, nullif},
        datetime::expr_fn::date_bin,
        regex::expr_fn::regexp_like,
    },
    functions_aggregate::expr_fn::{avg, count, first_value, max, min, stddev, sum},
    logical_expr::{ExprFunctionExt, expr_fn::cast},
    prelude::{DataFrame, Expr, lit},
};
use futures::TryStreamExt;

fn column(m: &Measurement, i: usize) -> Expr {
    Expr::Column(Column::from_name(m.schema.columns[i].name.clone()))
}
/// A tag as output. An empty one counts as absent.
fn tag(m: &Measurement, i: usize) -> Expr {
    if m.unchecked() {
        nullif(column(m, i), lit(""))
    } else {
        column(m, i)
    }
}
/// The column a condition refers to. A field can have one per kind of value.
fn operand(m: &Measurement, name: &str, class: Option<Class>) -> Option<usize> {
    let kind = |i: usize| Class::of(m.schema.columns[i].kind);
    let v = &m.view;
    let named = || {
        let fields = v.tags.iter().chain(&v.fields);
        fields.filter(|c| c.alias == name).map(|c| c.idx)
    };
    if name == "time" {
        return Some(v.time);
    }
    named()
        .find(|&i| class.is_some() && kind(i) == class)
        .or_else(|| named().next())
}
fn stamp(ns: i64) -> Expr {
    lit(ScalarValue::TimestampNanosecond(
        Some(ns),
        Some("UTC".into()),
    ))
}

// Only AND-protected bounds can delimit gap filling or directory lookups.
// The full predicate (including OR and strict inequalities) always runs in DF.
pub(super) fn bounds(q: &Query, now: i64) -> (i64, i64) {
    fn visit(p: &Predicate, b: &mut (i64, i64)) {
        if let Predicate::And(xs) = p {
            for x in xs {
                visit(x, b);
            }
            return;
        }
        let (lo, hi) = b;
        if let Predicate::Compare(_, op, Value::Time(n)) = p {
            match op.as_str() {
                "=" => {
                    *lo = (*lo).max(*n);
                    *hi = (*hi).min(*n);
                }
                ">" => *lo = (*lo).max(n.saturating_add(1)),
                ">=" => *lo = (*lo).max(*n),
                "<" => *hi = (*hi).min(n.saturating_sub(1)),
                "<=" => *hi = (*hi).min(*n),
                _ => (),
            }
        }
    }
    let mut b = (i64::MIN, i64::MAX);
    visit(&q.predicate, &mut b);
    if q.window.is_some() && b.1 == i64::MAX {
        b.1 = now;
    }
    b
}

fn predicate(p: &Predicate, m: &Measurement) -> Expr {
    let expr = |x| predicate(x, m);
    match p {
        Predicate::And(xs) => xs
            .iter()
            .map(expr)
            .reduce(Expr::and)
            .unwrap_or_else(|| lit(true)),
        Predicate::Or(xs) => xs
            .iter()
            .map(expr)
            .reduce(Expr::or)
            .unwrap_or_else(|| lit(false)),
        Predicate::Match(name, re, positive) => {
            let Some(i) = operand(m, name, Some(Class::Text)) else {
                return lit(re.is_match("") == *positive);
            };
            let c = &m.schema.columns[i];
            if c.kind != Kind::Text {
                return lit(re.is_match("") == *positive);
            }
            let mut x = column(m, i);
            if c.nullable {
                x = coalesce(vec![x, lit("")]);
            }
            let m = regexp_like(x, lit(re.as_str().to_owned()), None);
            if *positive { m } else { !m }
        }
        Predicate::Compare(name, op, value) => {
            let Some(i) = operand(m, name, value.kind().and_then(Class::of)) else {
                return lit(false);
            };
            let kind = m.schema.columns[i].kind;
            let x = column(m, i);
            let y = match value {
                Value::Time(n) if kind == Kind::Time => stamp(*n),
                Value::Text(s) if kind == Kind::Text => lit(s.clone()),
                Value::Bool(b) if kind == Kind::Bool => lit(*b),
                Value::Int(n) if kind.numeric() => lit(*n),
                Value::Uint(n) if kind.numeric() => lit(*n),
                Value::Float(n) if kind.numeric() => lit(*n),
                _ => return lit(false),
            };
            match op.as_str() {
                "=" => x.eq(y),
                "!=" => x.not_eq(y),
                "<" => x.lt(y),
                "<=" => x.lt_eq(y),
                ">" => x.gt(y),
                ">=" => x.gt_eq(y),
                _ => lit(false),
            }
        }
    }
}

fn frame(q: &Query, m: &Measurement, discovery: bool) -> Result<DataFrame> {
    let source = if discovery && tag_predicate(&q.predicate, &m.view) {
        m.discovery(bounds(q, i64::MAX))
    } else {
        m.provider()
    };
    let mut df = empty_context()?.read_table(source).map_err(df_error)?;
    if let Some((i, name)) = &m.fixed {
        df = df
            .filter(column(m, *i).eq(lit(name.clone())))
            .map_err(df_error)?;
    }
    if m.unchecked() {
        df = df
            .filter(column(m, m.view.time).is_not_null())
            .map_err(df_error)?;
    }
    if matches!(&q.predicate, Predicate::And(xs) if xs.is_empty()) {
        return Ok(df);
    }
    df.filter(predicate(&q.predicate, m)).map_err(df_error)
}

async fn stream(
    df: DataFrame,
    kinds: &[Kind],
    budget: &mut Budget<'_>,
    mut emit: impl FnMut(Row, &mut Budget<'_>) -> Result<()>,
) -> Result<()> {
    let cancel = budget.cancel.clone();
    tokio::select! {
        _=cancel.cancelled()=>Err(Error::new("57014","query cancelled")),
        r=async{
            let mut batches=df.execute_stream().await.map_err(df_error)?;
            while let Some(b)=batches.try_next().await.map_err(df_error)?{
                budget.spend(0)?;
                for row in crate::columnar::rows(&b,kinds)?{
                    emit(row,budget)?;
                }
            }
            Ok(())
        }=>r,
    }
}

fn within(df: DataFrame, m: &Measurement, (from, to): (i64, i64)) -> Result<DataFrame> {
    let time = || column(m, m.view.time);
    let mut df = df;
    if from != i64::MIN {
        df = df.filter(time().gt_eq(stamp(from))).map_err(df_error)?;
    }
    if to != i64::MAX {
        df = df.filter(time().lt_eq(stamp(to))).map_err(df_error)?;
    }
    Ok(df)
}
/// Whether any row selected by the statement has a value in this column.
pub(super) async fn present(
    q: &Query,
    m: &Measurement,
    col: usize,
    now: i64,
    budget: &mut Budget<'_>,
) -> Result<bool> {
    let df = within(frame(q, m, false)?, m, bounds(q, now))?
        .filter(column(m, col).is_not_null())
        .and_then(|d| d.select(vec![column(m, m.view.time)]))
        .and_then(|d| d.limit(0, Some(1)))
        .map_err(df_error)?;
    let mut found = false;
    stream(df, &[Kind::Time], budget, |_, _| {
        found = true;
        Ok(())
    })
    .await?;
    Ok(found)
}
/// Names of the measurements in a stored query and which of the given columns
/// they use, from one scan.
pub(super) async fn usage(
    m: &Measurement,
    by: usize,
    names: Option<&BTreeSet<String>>,
    cols: &[usize],
    bounds: (i64, i64),
    budget: &mut Budget<'_>,
) -> Result<BTreeMap<String, BTreeSet<usize>>> {
    let mut df = empty_context()?
        .read_table(m.provider())
        .map_err(df_error)?;
    df = within(df, m, bounds)?
        .filter(column(m, m.view.time).is_not_null())
        .map_err(df_error)?;
    if let Some(names) = names {
        let list = names.iter().map(|n| lit(n.clone())).collect();
        df = df
            .filter(column(m, by).in_list(list, false))
            .map_err(df_error)?;
    }
    let counts = cols
        .iter()
        .enumerate()
        .map(|(i, &c)| {
            let x = if m.schema.columns[c].role == crate::schema::Role::Tag {
                tag(m, c)
            } else {
                column(m, c)
            };
            count(x).alias(format!("__c{i}"))
        })
        .collect();
    let df = df
        .aggregate(vec![column(m, by).alias("__name")], counts)
        .map_err(df_error)?;
    let mut kinds = vec![Kind::Text];
    kinds.resize(cols.len() + 1, Kind::I64);
    let mut found = BTreeMap::new();
    stream(df, &kinds, budget, |row, budget| {
        let Some(name) = row[0].text().filter(|n| !n.is_empty()) else {
            return Ok(());
        };
        budget.spend(128 + name.len() + cols.len() * 16)?;
        if found.len() >= MAX_GROUPS {
            return Err(Error::limit("too many measurements"));
        }
        let used = cols
            .iter()
            .zip(&row[1..])
            .filter(|(_, n)| **n != Value::Int(0))
            .map(|(&c, _)| c)
            .collect();
        found.insert(name.to_owned(), used);
        Ok(())
    })
    .await?;
    Ok(found)
}

pub(super) async fn exists(q: &Query, m: &Measurement, budget: &mut Budget<'_>) -> Result<bool> {
    let df = frame(q, m, true)?
        .select(vec![column(m, m.view.time)])
        .and_then(|d| d.limit(0, Some(1)))
        .map_err(df_error)?;
    let mut found = false;
    stream(df, &[Kind::Time], budget, |_, _| {
        found = true;
        Ok(())
    })
    .await?;
    Ok(found)
}

pub(super) async fn tag_values(
    q: &Query,
    m: &Measurement,
    keys: &Name,
    budget: &mut Budget<'_>,
) -> Result<Vec<Row>> {
    let mut values = BTreeSet::new();
    for key in m.view.tags.iter().filter(|t| keys.matches(&t.alias)) {
        let df = frame(q, m, true)?
            .select(vec![tag(m, key.idx).alias("__tag")])
            .and_then(DataFrame::distinct)
            .map_err(df_error)?;
        stream(df, &[Kind::Text], budget, |mut row, budget| {
            if let Some(Value::Text(s)) = row.pop() {
                budget.spend(128 + key.alias.len() + s.len())?;
                values.insert((key.alias.clone(), s));
                if values.len() > MAX_ROWS {
                    return Err(Error::limit("too many tag values"));
                }
            }
            Ok(())
        })
        .await?;
    }
    Ok(values
        .into_iter()
        .map(|(k, v)| vec![Value::Text(k), Value::Text(v)])
        .collect())
}

fn aggregate_expr(c: &aggregate::Select, m: &Measurement, time: &Expr) -> Result<Expr> {
    let x = column(m, c.col);
    let float = || cast(x.clone(), Kind::F64.arrow());
    Ok(match c.func {
        F::Count => count(x),
        F::Mean => avg(float()),
        F::Min => min(x),
        F::Max => max(x),
        // Share the exact same aggregate nodes as explicit min/max. Casting
        // their inputs can create duplicate fields after cast simplification.
        F::Spread => cast(max(x.clone()), Kind::F64.arrow()) - cast(min(x), Kind::F64.arrow()),
        F::Stddev => stddev(float()),
        // Build FILTER and ORDER BY together. A fresh aggregate builder
        // replaces ordering previously attached to first_value.
        F::First | F::Last => first_value(x.clone(), vec![])
            .filter(x.is_not_null())
            .order_by(vec![time.clone().sort(c.func == F::First, false)])
            .build()
            .map_err(df_error)?,
        F::Sum if c.field.kind == Kind::F64 => sum(float()),
        // Sum integers in a wider type before the checked Arrow result conversion.
        F::Sum => sum(cast(x, Kind::Decimal(38, 0).arrow())),
        F::Raw => return Err(Error::invalid("mixed aggregate and raw columns")),
    })
}

pub(super) async fn select(
    q: &Query,
    m: &Measurement,
    cols: &[aggregate::Select],
    tags: &BTreeMap<String, usize>,
    bounds: (i64, i64),
    budget: &mut Budget<'_>,
) -> Result<BTreeMap<Tags, Group>> {
    let time = column(m, m.view.time);
    let mut df = frame(q, m, false)?;
    if q.window.is_some() {
        df = df
            .filter(time.clone().lt_eq(stamp(bounds.1)))
            .map_err(df_error)?;
    }
    if cols.iter().all(|c| m.schema.columns[c.col].nullable) {
        let selected = cols.iter().map(|c| c.col).collect::<BTreeSet<_>>();
        let present = selected
            .into_iter()
            .map(|i| column(m, i).is_not_null())
            .reduce(Expr::or)
            .ok_or_else(|| Error::invalid("no fields selected"))?;
        df = df.filter(present).map_err(df_error)?;
    }
    let raw = cols[0].func == F::Raw;
    let selector = q.window.is_none()
        && cols.len() == 1
        && matches!(cols[0].func, F::Min | F::Max | F::First | F::Last);
    let global = !raw && tags.is_empty() && q.window.is_none();
    let mut by: Vec<_> = tags
        .values()
        .enumerate()
        .map(|(j, &i)| tag(m, i).alias(format!("__tag{j}")))
        .collect();
    let mut kinds = vec![Kind::Text; by.len()];
    if raw {
        df = df
            .sort(vec![time.clone().sort(!q.descending, false)])
            .map_err(df_error)?;
        if tags.is_empty() && q.limit.saturating_add(q.offset) <= MAX_ROWS {
            df = df.limit(0, Some(q.limit + q.offset)).map_err(df_error)?;
            Source::plan_time_limit(df.logical_plan());
        }
        by.push(time.alias("__time"));
        kinds.push(Kind::Time);
        by.extend(
            cols.iter()
                .enumerate()
                .map(|(i, c)| column(m, c.col).alias(format!("__v{i}"))),
        );
        df = df.select(by).map_err(df_error)?;
    } else {
        let mut aggs = vec![];
        if let Some((width, offset)) = q.window {
            by.push(
                date_bin(
                    lit(ScalarValue::new_interval_mdn(0, 0, width)),
                    time.clone(),
                    stamp(offset),
                )
                .alias("__time"),
            );
            kinds.push(Kind::Time);
        } else if selector {
            // InfluxQL returns the source timestamp for a single selector.
            let ts = match cols[0].func {
                F::First => min(time.clone()),
                F::Last => max(time.clone()),
                f => first_value(
                    time.clone(),
                    vec![
                        column(m, cols[0].col).sort(f == F::Min, false),
                        time.clone().sort(true, false),
                    ],
                ),
            };
            aggs.push(ts.alias("__time"));
            kinds.push(Kind::Time);
        }
        for (i, c) in cols.iter().enumerate() {
            aggs.push(aggregate_expr(c, m, &time)?.alias(format!("__v{i}")));
        }
        if global {
            aggs.push(count(lit(1i64)).alias("__samples"));
        }
        df = df.aggregate(by, aggs).map_err(df_error)?;
    }
    kinds.extend(cols.iter().map(|c| c.field.kind));
    if global {
        kinds.push(Kind::I64);
    }
    let mut groups = BTreeMap::<Tags, Group>::new();
    let mut n = 0;
    stream(df, &kinds, budget, |mut row, budget| {
        if global && row.pop() == Some(Value::Int(0)) {
            return Ok(());
        }
        n += 1;
        if n > MAX_ROWS {
            return Err(Error::limit("too many matching points or time buckets"));
        }
        let key = tags
            .keys()
            .zip(row.drain(..tags.len()))
            .filter_map(|(k, v)| Some((k.clone(), v.text()?.to_owned())))
            .collect::<Tags>();
        if !groups.contains_key(&key) {
            if groups.len() >= MAX_GROUPS {
                return Err(Error::limit("too many series"));
            }
            budget.spend(
                256 + key
                    .iter()
                    .map(|(k, v)| k.len() + v.len() + 64)
                    .sum::<usize>(),
            )?;
        }
        budget.spend(128 + row.iter().map(Value::bytes).sum::<usize>())?;
        let g = groups.entry(key).or_default();
        if raw {
            g.points.push(row);
            return Ok(());
        }
        if row
            .iter()
            .any(|v| matches!(v,Value::Float(x) if !x.is_finite()))
        {
            return Err(Error::new(
                "22003",
                "aggregate result outside supported range",
            ));
        }
        let ts = if q.window.is_some() || selector {
            let Value::Time(ts) = row.remove(0) else {
                return Err(Error::invalid("missing result timestamp"));
            };
            ts
        } else if bounds.0 == i64::MIN {
            0
        } else {
            bounds.0
        };
        if g.buckets.insert(ts, row).is_some() {
            return Err(Error::internal("duplicate aggregate bucket"));
        }
        Ok(())
    })
    .await?;
    Ok(groups)
}
