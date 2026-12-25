//! PromQL plans for the same DataFusion context and native provider as SQL.
//! Only generated column IDs and validated integers enter internal SQL.
//! Metric, label and matcher values always enter as DataFusion expressions.
use super::*;
use crate::sql::query::{df_error, empty_context};
use datafusion::{
    arrow::{array::Int64Array, record_batch::RecordBatch},
    common::{Column, ScalarValue},
    functions::{core::expr_fn::coalesce, regex::expr_fn::regexp_like},
    logical_expr::expr_fn::cast,
    prelude::{DataFrame, Expr as D, SessionContext, lit},
};
use futures::TryStreamExt;
use std::sync::Arc;

const LABEL_BYTES: usize = 96 << 20;
const MAX_WORK: usize = 40_000_000;
type Names = Vec<(String, String)>;

fn label_set(names: &Names, row: &[Value]) -> Labels {
    names
        .iter()
        .zip(row)
        .filter_map(|((name, _), x)| Some((name.clone(), x.text()?.to_owned())))
        .collect()
}
fn charge(labels: &Labels, remaining: &mut usize) -> Result<()> {
    let size = 192
        + labels
            .iter()
            .map(|(k, v)| k.len() + v.len() + 64)
            .sum::<usize>();
    *remaining = remaining
        .checked_sub(size)
        .ok_or_else(|| Error::limit("PromQL label budget reached"))?;
    Ok(())
}

struct Input {
    df: DataFrame,
    names: Names,
    multiple: bool,
}

fn input(
    ctx: &SessionContext,
    db: &Database,
    v: &VectorSelector,
    from: i64,
    to: i64,
    metadata: bool,
) -> Result<Option<Input>> {
    if !v.matchers.or_matchers.is_empty() || v.at.is_some() {
        return Err(Error::unsupported(
            "OR matchers and @ modifiers are unsupported",
        ));
    }
    if from > i64::MAX / MS || to < i64::MIN.div_euclid(MS) {
        return Ok(None);
    }
    let mut sources = BTreeMap::new();
    let mut tags = BTreeSet::new();
    for view in db.views.values() {
        // Resolves joined tags, whose names must be valid labels as well.
        let table = Arc::new(db.measurement(view)?);
        let view = &table.view;
        if view
            .tags
            .iter()
            .any(|m| m.alias.starts_with("__") || !valid_label(&m.alias, false))
        {
            continue;
        }
        for field in view
            .fields
            .iter()
            .filter(|m| table.schema.columns[m.idx].kind.numeric())
        {
            let metric = format!("{}_{}", view.name, field.alias);
            if !valid_label(&metric, true)
                || v.name.as_ref().is_some_and(|s| s != &metric)
                || v.matchers
                    .matchers
                    .iter()
                    .any(|m| m.name == NAME && !m.is_match(&metric))
            {
                continue;
            }
            if sources
                .insert(metric.clone(), (table.clone(), field.idx))
                .is_some()
            {
                return Err(Error::invalid(format!(
                    "ambiguous Prometheus metric {metric}"
                )));
            }
            tags.extend(view.tags.iter().map(|m| m.alias.clone()));
        }
    }
    let names: Names = std::iter::once(NAME.to_owned())
        .chain(tags)
        .enumerate()
        .map(|(i, name)| (name, format!("k{i}")))
        .collect();
    let mut frames = vec![];
    let stamp = |ns| {
        lit(ScalarValue::TimestampNanosecond(
            Some(ns),
            Some("UTC".into()),
        ))
    };
    let lower = from.saturating_mul(MS);
    let upper = to.saturating_add(1).saturating_mul(MS).saturating_sub(1);
    let upper = if to >= i64::MAX / MS { i64::MAX } else { upper };
    'metrics: for (metric, (t, field)) in sources {
        let view = &t.view;
        let col = |i: usize| D::Column(Column::from_name(t.schema.columns[i].name.clone()));
        let time = col(view.time);
        let x = col(field);
        let mut df = ctx.read_table(t.provider()).map_err(df_error)?;
        for test in [
            time.clone().gt_eq(stamp(lower)),
            time.clone().lt_eq(stamp(upper)),
            x.clone().is_not_null(),
        ] {
            df = df.filter(test).map_err(df_error)?;
        }
        let tag = |name: &str| view.tags.iter().find(|m| m.alias == name).map(|m| m.idx);
        for m in v.matchers.matchers.iter().filter(|m| m.name != NAME) {
            let Some(i) = tag(&m.name) else {
                if !m.is_match("") {
                    continue 'metrics;
                }
                continue;
            };
            let mut l = col(i);
            // Missing labels match the empty string. Preserve direct equality pushdown.
            if t.schema.columns[i].nullable && m.is_match("") {
                l = coalesce(vec![l, lit("")]);
            }
            let test = match &m.op {
                MatchOp::Equal => l.eq(lit(m.value.clone())),
                MatchOp::NotEqual => l.not_eq(lit(m.value.clone())),
                MatchOp::Re(re) => regexp_like(l, lit(re.as_str().to_owned()), None),
                MatchOp::NotRe(re) => !regexp_like(l, lit(re.as_str().to_owned()), None),
            };
            df = df.filter(test).map_err(df_error)?;
        }
        let mut projection = vec![lit(metric).alias("k0")];
        for (name, key) in names.iter().skip(1) {
            projection.push(
                tag(name)
                    .map(col)
                    .unwrap_or_else(|| lit(ScalarValue::Utf8(None)))
                    .alias(key),
            );
        }
        if !metadata {
            projection.push(cast(time, Kind::I64.arrow()).alias("ns"));
            projection.push(cast(x, Kind::F64.arrow()).alias("x"));
        }
        frames.push(df.select(projection).map_err(df_error)?);
    }
    let multiple = frames.len() > 1;
    let Some(mut df) = frames.pop() else {
        return Ok(None);
    };
    for f in frames {
        df = df.union(f).map_err(df_error)?;
    }
    Ok(Some(Input {
        df,
        names,
        multiple,
    }))
}

pub(super) async fn discovery(
    db: &Database,
    v: &VectorSelector,
    from: i64,
    to: i64,
    cancel: &CancellationToken,
) -> Result<BTreeSet<Labels>> {
    let mut sets = BTreeSet::new();
    let mut remaining = LABEL_BYTES;
    let ctx = empty_context()?;
    let Some(Input { df, names, .. }) = input(&ctx, db, v, from, to, true)? else {
        return Ok(sets);
    };
    let kinds = vec![Kind::Text; names.len()];
    let df = df.distinct().map_err(df_error)?;
    tokio::select! {
        _=cancel.cancelled()=>Err(Error::new("57014","query cancelled")),
        r=async{
            let mut batches=df.execute_stream().await.map_err(df_error)?;
            while let Some(b)=batches.try_next().await.map_err(df_error)?{
                for row in crate::columnar::rows(&b,&kinds)?{
                    let labels=label_set(&names,&row);
                    charge(&labels,&mut remaining)?;
                    sets.insert(labels);
                    if sets.len()>MAX_RESULT{return Err(Error::limit("too many series"));}
                }
            }
            Ok(sets)
        }=>r,
    }
}

fn keys(names: &Names) -> String {
    names
        .iter()
        .map(|(_, key)| key.as_str())
        .collect::<Vec<_>>()
        .join(",")
}
fn group_keys(names: &Names) -> String {
    if names.is_empty() {
        String::new()
    } else {
        format!("{},", keys(names))
    }
}

struct Window<'a> {
    selector: &'a VectorSelector,
    func: &'a str,
    width: i64,
    offset: i64,
    outer: Vec<&'a parser::AggregateExpr>,
}
impl<'a> Window<'a> {
    fn parse(mut e: &'a Expr) -> Result<Self> {
        let mut outer = vec![];
        let (selector, width, func) = loop {
            match e {
                Expr::Paren(p) => e = &p.expr,
                Expr::Aggregate(a) => {
                    outer.push(a);
                    e = &a.expr;
                }
                Expr::VectorSelector(v) => break (v, LOOKBACK, "instant"),
                Expr::Call(f) if f.args.args.len() == 1 => {
                    let Expr::MatrixSelector(m) = f.args.args[0].as_ref() else {
                        return Err(Error::unsupported("expected a direct range selector"));
                    };
                    break (
                        &m.vs,
                        m.range
                            .as_millis()
                            .try_into()
                            .map_err(|_| Error::invalid("range too large"))?,
                        f.func.name,
                    );
                }
                _ => {
                    return Err(Error::unsupported(
                        "expected vector selector, range function or aggregate",
                    ));
                }
            }
        };
        let offset = match selector.offset {
            Some(Offset::Pos(d)) => d.as_millis() as i128,
            Some(Offset::Neg(d)) => -(d.as_millis() as i128),
            None => 0,
        };
        if offset.abs() > i128::from(i64::MAX / MS) * 2 || !(1..=i64::MAX / MS * 2).contains(&width)
        {
            return Err(Error::invalid("invalid range or offset"));
        }
        let w = Self {
            selector,
            func,
            width,
            offset: offset as i64,
            outer,
        };
        w.expression()?;
        for a in &w.outer {
            aggregate(&a.op.to_string())?;
        }
        Ok(w)
    }

    fn expression(&self) -> Result<&'static str> {
        Ok(match self.func {
            "instant" | "last_over_time" => "first_value(x ORDER BY ms DESC)",
            "first_over_time" => "first_value(x ORDER BY ms ASC)",
            "avg_over_time" => "avg(x)",
            "sum_over_time" => "sum(x)",
            "min_over_time" => "min(x)",
            "max_over_time" => "max(x)",
            "count_over_time" => "count(*)",
            "present_over_time" => "max(1)",
            "stddev_over_time" => "stddev_pop(x)",
            "stdvar_over_time" => "var_pop(x)",
            "changes" => "sum(CASE WHEN x<>prev THEN 1 ELSE 0 END)",
            "resets" => "sum(CASE WHEN x<prev THEN 1 ELSE 0 END)",
            "idelta" => "first_value(x-prev ORDER BY ms DESC)",
            "irate" => {
                "first_value((CASE WHEN x<prev THEN x ELSE x-prev END)*1000.0/(ms-prev_ms) ORDER BY ms DESC)"
            }
            other => {
                return Err(Error::unsupported(format!(
                    "unsupported PromQL function {other}"
                )));
            }
        })
    }
}

fn aggregate(op: &str) -> Result<&'static str> {
    Ok(match op {
        "sum" => "sum(x)",
        "count" => "count(*)",
        "min" => "min(x)",
        "max" => "max(x)",
        "avg" => "avg(x)",
        "group" => "max(1)",
        _ => return Err(Error::unsupported(format!("unsupported aggregate {op}"))),
    })
}

// A sample at m belongs exactly to evaluations with m <= t-offset < m+width.
// Expand only those step numbers. Bound the total work before allocating lists.
async fn bounded(df: DataFrame) -> Result<Vec<RecordBatch>> {
    let mut batches = df.execute_stream().await.map_err(df_error)?;
    let mut out = vec![];
    let mut remaining = MAX_SAMPLES;
    let mut work = MAX_WORK;
    let mut bytes = 128usize << 20;
    while let Some(b) = batches.try_next().await.map_err(df_error)? {
        if b.num_rows() == 0 {
            continue;
        }
        bytes = bytes
            .checked_sub(b.get_array_memory_size())
            .ok_or_else(|| Error::limit("PromQL batch memory limit reached"))?;
        let ints = |name: &str| {
            b.column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| Error::internal("bad window bounds"))
        };
        let (counts, lo, hi) = (ints("n")?, ints("lo")?, ints("hi")?);
        let (mut begin, mut size) = (0, 0);
        for i in 0..b.num_rows() {
            remaining = remaining
                .checked_sub(counts.value(i) as usize)
                .ok_or_else(|| Error::limit("PromQL sample limit reached"))?;
            let n = (hi.value(i) - lo.value(i) + 1).max(0) as usize;
            work = work
                .checked_sub(n)
                .ok_or_else(|| Error::limit("PromQL evaluation budget reached"))?;
            if size + n > 32768 {
                out.push(b.slice(begin, i - begin));
                begin = i;
                size = 0;
            }
            size += n;
        }
        out.push(b.slice(begin, b.num_rows() - begin));
    }
    Ok(out)
}

async fn execute(db: &Database, w: Window<'_>, r: Range) -> Result<Series> {
    let ctx = empty_context()?;
    let start = r.start - w.offset;
    let last = (r.end - r.start) / r.step;
    let Some(Input {
        df,
        mut names,
        multiple,
    }) = input(
        &ctx,
        db,
        w.selector,
        start - w.width + 1,
        start + last * r.step,
        false,
    )?
    else {
        return Ok(Series::new());
    };
    let labels = keys(&names);
    let df = df.limit(0, Some(MAX_SAMPLES + 1)).map_err(df_error)?;
    ctx.register_table("points", df.into_view())
        .map_err(df_error)?;
    // A one-step evaluation never needs a large stride in arithmetic.
    let step = if last == 0 { 1 } else { r.step };
    let width = w.width;
    let latest = matches!(w.func, "instant" | "last_over_time");
    // Integer division truncates toward zero. Floor negative nanoseconds and
    // use ceil((ms-start)/step) clamped at zero for the first eligible tick.
    let samples = format!(
        "SELECT {labels}, ns / 1000000 - CASE WHEN ns % 1000000 < 0 THEN 1 ELSE 0 END AS ms, ns, x FROM points"
    );
    let lo = format!("greatest(0, (ms - ({start}) + {step} - 1) / {step})");
    let hi = format!("least({last}, (ms - ({start}) + {width} - 1) / {step})");
    let intervals = if latest {
        // For lookback only the newest point in a tick can win. Stop carrying
        // it forward at expiry or when a newer point takes over.
        let end = if last == 0 {
            hi
        } else {
            format!(
                "least({hi},coalesce(lead(lo) OVER (PARTITION BY {labels} ORDER BY lo)-1,{last}))"
            )
        };
        format!(
            "WITH samples AS ({samples}), ranked AS (
                SELECT {labels}, {lo} AS lo, max(ms) AS ms,
                       first_value(x ORDER BY ns DESC) AS x, count(*) AS n
                FROM samples GROUP BY {labels}, {lo}
             ) SELECT *, {end} AS hi FROM ranked"
        )
    } else {
        format!(
            "WITH samples AS ({samples}), dedup AS (
                SELECT {labels}, ms, first_value(x ORDER BY ns DESC) AS x, count(*) AS n
                FROM samples GROUP BY {labels}, ms
             ) SELECT *, {lo} AS lo, {hi} AS hi FROM dedup"
        )
    };
    let plan = ctx.sql(&intervals).await.map_err(df_error)?;
    let batches = bounded(plan).await?;
    if batches.is_empty() {
        return Ok(Series::new());
    }
    ctx.register_table(
        "ticks",
        ctx.read_batches(batches).map_err(df_error)?.into_view(),
    )
    .map_err(df_error)?;
    let ticks = if step >= width || last == 0 {
        "lo"
    } else {
        "unnest(range(lo,hi+1))"
    };
    let mut rows = format!("SELECT *, {ticks} AS tick FROM ticks WHERE lo<=hi");
    if matches!(w.func, "changes" | "resets" | "idelta" | "irate") {
        let over = format!("PARTITION BY {labels},tick ORDER BY ms");
        rows = format!(
            "SELECT *, lag(x) OVER ({over}) AS prev, lag(ms) OVER ({over}) AS prev_ms FROM ({rows})"
        );
    }
    let keep = if matches!(w.func, "irate" | "idelta") {
        "WHERE prev IS NOT NULL"
    } else {
        ""
    };
    let expr = w.expression()?;
    let mut sql = if latest {
        format!("SELECT {labels},tick,x FROM ({rows})")
    } else {
        format!(
            "SELECT {labels}, tick, CAST({expr} AS DOUBLE) AS x FROM ({rows}) {keep} GROUP BY {labels},tick"
        )
    };
    let drop_name = !latest;
    if drop_name {
        names.remove(0);
    }
    // Check ambiguous label sets before outer aggregation hides the collision.
    if drop_name && multiple {
        let base = ctx
            .sql(&sql)
            .await
            .map_err(df_error)?
            .limit(0, Some(MAX_RESULT + 1))
            .map_err(df_error)?;
        let batches = base.collect().await.map_err(df_error)?;
        if batches.iter().map(RecordBatch::num_rows).sum::<usize>() > MAX_RESULT {
            return Err(Error::limit("too many result samples"));
        }
        if batches.iter().all(|b| b.num_rows() == 0) {
            return Ok(Series::new());
        }
        ctx.register_table(
            "rollups",
            ctx.read_batches(batches).map_err(df_error)?.into_view(),
        )
        .map_err(df_error)?;
        let group = if names.is_empty() {
            String::new()
        } else {
            format!("GROUP BY {}", keys(&names))
        };
        let check=ctx.sql(&format!("SELECT count(distinct k0) AS n FROM rollups {group} HAVING count(distinct k0)>1 LIMIT 1")).await.map_err(df_error)?;
        if check
            .collect()
            .await
            .map_err(df_error)?
            .iter()
            .any(|b| b.num_rows() > 0)
        {
            return Err(Error::invalid("duplicate label set in result"));
        }
        sql = "SELECT * FROM rollups".into();
    }
    for a in w.outer.iter().rev() {
        names.retain(|(k, _)| {
            a.modifier.as_ref().is_some_and(|m| {
                (k != NAME || m.is_include()) && m.labels().labels.contains(k) == m.is_include()
            })
        });
        let prefix = group_keys(&names);
        let expr = aggregate(&a.op.to_string())?;
        sql = format!(
            "SELECT {prefix}tick, CAST({expr} AS DOUBLE) AS x FROM ({sql}) GROUP BY {prefix}tick"
        );
    }
    let prefix = group_keys(&names);
    let df = ctx
        .sql(&format!(
            "SELECT {prefix}tick,x FROM ({sql}) ORDER BY tick LIMIT {}",
            MAX_RESULT + 1
        ))
        .await
        .map_err(df_error)?;
    let mut stream = df.execute_stream().await.map_err(df_error)?;
    let mut kinds = vec![Kind::Text; names.len()];
    kinds.extend([Kind::I64, Kind::F64]);
    let mut out = Series::new();
    let mut bytes = LABEL_BYTES;
    let mut remaining = MAX_RESULT;
    while let Some(b) = stream.try_next().await.map_err(df_error)? {
        remaining = remaining
            .checked_sub(b.num_rows())
            .ok_or_else(|| Error::limit("too many result samples"))?;
        for row in crate::columnar::rows(&b, &kinds)? {
            let labels = label_set(&names, &row);
            if !out.contains_key(&labels) {
                charge(&labels, &mut bytes)?;
            }
            let [Value::Int(tick), Value::Float(x)] = &row[names.len()..] else {
                return Err(Error::internal("bad PromQL output"));
            };
            out.entry(labels)
                .or_default()
                .push((r.start + tick * step, *x));
        }
    }
    Ok(out)
}

pub(super) async fn evaluate(
    db: &Database,
    e: &Expr,
    r: Range,
    cancel: &CancellationToken,
) -> Result<Series> {
    let w = Window::parse(e)?;
    tokio::select! {
        _=cancel.cancelled()=>Err(Error::new("57014","query cancelled")),
        result=execute(db,w,r)=>result,
    }
}
