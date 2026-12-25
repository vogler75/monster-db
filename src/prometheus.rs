//! Prometheus's read-only v1 API over numeric columns of registered
//! measurements. PromQL has millisecond samples and left-open range selectors.
use crate::{
    engine::Database,
    error::{Error, Result},
    server::{App, series_query},
    table::Filter,
    value::{self, Field, Kind, Output, Value},
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{OriginalUri, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::get,
};
use promql_parser::{
    label::{MatchOp, Matcher},
    parser::{self, Expr, Offset, VectorSelector},
};
use serde_json::{Value as J, json};
use std::collections::{BTreeMap, BTreeSet};
use tokio_util::sync::CancellationToken;

const MS: i64 = 1_000_000;
const LOOKBACK: i64 = 300_000;
const MAX_SAMPLES: usize = 2_000_000;
const MAX_RESULT: usize = 250_000;
const NAME: &str = "__name__";
type Labels = BTreeMap<String, String>;
type Series = BTreeMap<Labels, Vec<(i64, f64)>>;
type Params = Vec<(String, String)>;

fn sample(t: i64, v: f64) -> J {
    let t = if t % 1000 == 0 {
        json!(t / 1000)
    } else {
        json!(t as f64 / 1000.0)
    };
    let v = if v == f64::INFINITY {
        "+Inf".to_owned()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        v.to_string()
    };
    json!([t, v])
}
fn parse(s: &str) -> Result<Expr> {
    if s.len() > 16 * 1024
        || s.matches(['(', '[', '{']).count() > 64
        || s.matches(['+', '-', '*', '/', '^', '%']).count() > 256
    {
        return Err(Error::limit("PromQL query too complex"));
    }
    parser::parse(s).map_err(Error::syntax)
}
fn millis(value: &str) -> Result<i64> {
    if let Ok(seconds) = value.parse::<f64>() {
        if seconds.is_finite() && seconds.abs() < 9_223_372_036.855 {
            return Ok((seconds * 1000.).round() as i64);
        }
        return Err(Error::invalid("timestamp outside supported range"));
    }
    value::parse_time(value).map(|t| t.div_euclid(MS))
}
fn step(value: &str) -> Result<i64> {
    let s = millis(value).or_else(|_| {
        promql_parser::util::parse_duration(value)
            .map_err(Error::invalid)
            .and_then(|d| {
                d.as_millis()
                    .try_into()
                    .map_err(|_| Error::invalid("step too large"))
            })
    })?;
    if s <= 0 {
        return Err(Error::invalid("step must be at least one millisecond"));
    }
    Ok(s)
}
fn valid_label(name: &str, metric: bool) -> bool {
    !name.is_empty()
        && name.bytes().enumerate().all(|(i, c)| {
            c.is_ascii_alphabetic()
                || c == b'_'
                || i > 0 && c.is_ascii_digit()
                || metric && c == b':'
        })
}
fn matched(ms: &[Matcher], labels: &Labels) -> bool {
    ms.iter()
        .all(|m| m.is_match(labels.get(&m.name).map_or("", String::as_str)))
}

fn samples(
    db: &Database,
    v: &VectorSelector,
    from: i64,
    to: i64,
    cancel: &CancellationToken,
) -> Result<Series> {
    if !v.matchers.or_matchers.is_empty() || v.at.is_some() {
        return Err(Error::unsupported(
            "OR matchers and @ modifiers are unsupported",
        ));
    }
    let mut out = Series::new();
    let mut metrics = BTreeSet::new();
    let mut remaining = MAX_SAMPLES;
    let mut memory = 96usize << 20;
    for view in db.views.values() {
        if view
            .tags
            .iter()
            .any(|m| m.alias.starts_with("__") || !valid_label(&m.alias, false))
        {
            continue;
        }
        let t = db.table(&view.table)?;
        for field in view
            .fields
            .iter()
            .filter(|m| t.schema.columns[m.idx].kind.numeric())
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
            if !metrics.insert(metric.clone()) {
                return Err(Error::invalid(format!(
                    "ambiguous Prometheus metric {metric}"
                )));
            }
            let mut f = Filter {
                start: from.saturating_mul(MS),
                end: to.saturating_mul(MS).saturating_add(MS - 1),
                ..Default::default()
            };
            for m in &v.matchers.matchers {
                if let Some(tag) = view.tags.iter().find(|t| t.alias == m.name) {
                    match &m.op {
                        MatchOp::Equal if !m.value.is_empty() => {
                            f.tags.insert(tag.idx, m.value.clone());
                        }
                        MatchOp::Re(re) => f.patterns.push((tag.idx, re.clone(), true)),
                        MatchOp::NotRe(re) => f.patterns.push((tag.idx, re.clone(), false)),
                        _ => (),
                    }
                }
            }
            let cols = std::iter::once(view.time)
                .chain([field.idx])
                .chain(view.tags.iter().map(|m| m.idx))
                .collect::<Vec<_>>();
            t.visit(&f, &cols, |rows| {
                if cancel.is_cancelled() {
                    return Err(Error::new("57014", "query cancelled"));
                }
                for r in rows {
                    let (Value::Time(ns), Some(x)) = (&r[0], r[1].number()) else {
                        continue;
                    };
                    let ms = ns.div_euclid(MS);
                    if ms < from || ms > to {
                        continue;
                    }
                    let mut tags = Labels::from([(NAME.into(), metric.clone())]);
                    for (m, val) in view.tags.iter().zip(&r[2..]) {
                        if let Some(tag) = val.text() {
                            tags.insert(m.alias.clone(), tag.to_owned());
                        }
                    }
                    if !matched(&v.matchers.matchers, &tags) {
                        continue;
                    }
                    if remaining == 0 {
                        return Err(Error::limit("PromQL sample limit reached"));
                    }
                    remaining -= 1;
                    if !out.contains_key(&tags) {
                        let bytes = 192
                            + tags
                                .iter()
                                .map(|(k, v)| k.len() + v.len() + 64)
                                .sum::<usize>();
                        memory = memory
                            .checked_sub(bytes)
                            .ok_or_else(|| Error::limit("PromQL label budget reached"))?;
                    }
                    out.entry(tags).or_default().push((*ns, x));
                }
                Ok(true)
            })?;
        }
    }
    for values in out.values_mut() {
        values.sort_unstable_by_key(|(t, _)| *t);
        // Keep the latest source point in each millisecond. Full ns precision
        // is preserved in storage and the other protocols.
        let mut i = 0;
        for j in 0..values.len() {
            let (t, x) = values[j];
            let t = t.div_euclid(MS);
            if i > 0 && values[i - 1].0 == t {
                i -= 1
            }
            values[i] = (t, x);
            i += 1;
        }
        values.truncate(i)
    }
    Ok(out)
}

#[derive(Clone, Copy)]
struct Range {
    start: i64,
    end: i64,
    step: i64,
    range: bool,
}
impl Range {
    fn new(start: i64, end: i64, step: i64, range: bool) -> Result<Self> {
        if end < start || step < 1 || start < i64::MIN / MS || end > i64::MAX / MS {
            return Err(Error::invalid("invalid evaluation interval"));
        }
        if (end - start) / step >= 11000 {
            return Err(Error::limit("more than 11000 evaluation points"));
        }
        Ok(Self {
            start,
            end,
            step,
            range,
        })
    }
}
fn window(op: &str, points: &[(i64, f64)]) -> Result<Option<f64>> {
    if points.is_empty() {
        return Ok(None);
    }
    let v = points.iter().map(|p| p.1);
    let len = points.len() as f64;
    let x = match op {
        "instant" | "last_over_time" => points.last().unwrap().1,
        "first_over_time" => points[0].1,
        "avg_over_time" => v.sum::<f64>() / len,
        "sum_over_time" => v.sum(),
        "max_over_time" => v.fold(f64::NEG_INFINITY, f64::max),
        "min_over_time" => v.fold(f64::INFINITY, f64::min),
        "count_over_time" => len,
        "present_over_time" => 1.0,
        "stddev_over_time" | "stdvar_over_time" => {
            let mean = v.clone().sum::<f64>() / len;
            let variance = v.map(|x| (x - mean).powi(2)).sum::<f64>() / len;
            if op == "stddev_over_time" {
                variance.sqrt()
            } else {
                variance
            }
        }
        "changes" => points.windows(2).filter(|p| p[0].1 != p[1].1).count() as f64,
        "resets" => points.windows(2).filter(|p| p[0].1 > p[1].1).count() as f64,
        "irate" | "idelta" => {
            if points.len() < 2 {
                return Ok(None);
            }
            let (a, b) = (points[points.len() - 2], points[points.len() - 1]);
            if op == "irate" {
                (if b.1 < a.1 { b.1 } else { b.1 - a.1 }) * 1000. / (b.0 - a.0) as f64
            } else {
                b.1 - a.1
            }
        }
        _ => {
            return Err(Error::unsupported(format!(
                "unsupported PromQL function {op}"
            )));
        }
    };
    Ok(Some(x))
}

fn evaluate(db: &Database, e: &Expr, range: Range, cancel: &CancellationToken) -> Result<Series> {
    let (vs, width, func) = match e {
        Expr::Paren(p) => return evaluate(db, &p.expr, range, cancel),
        Expr::Aggregate(a) => {
            let op = a.op.to_string();
            if !matches!(&*op, "sum" | "count" | "min" | "max" | "avg" | "group") {
                return Err(Error::unsupported(format!("unsupported aggregate {op}")));
            }
            let mut buckets = BTreeMap::<Labels, BTreeMap<i64, (f64, usize)>>::new();
            for (mut labels, points) in evaluate(db, &a.expr, range, cancel)? {
                if let Some(m) = &a.modifier {
                    labels.retain(|k, _| {
                        (k != NAME || m.is_include())
                            && m.labels().labels.contains(k) == m.is_include()
                    });
                } else {
                    labels.clear()
                }
                let data = buckets.entry(labels).or_default();
                for (ts, v) in points {
                    let entry = data.entry(ts).or_default();
                    entry.0 = match op.as_str() {
                        "min" if entry.1 != 0 => entry.0.min(v),
                        "max" if entry.1 != 0 => entry.0.max(v),
                        "group" => 1.,
                        "count" => entry.0 + 1.,
                        _ => entry.0 + v,
                    };
                    entry.1 += 1;
                }
            }
            return Ok(buckets
                .into_iter()
                .map(|(labels, values)| {
                    (
                        labels,
                        values
                            .into_iter()
                            .map(|(t, (v, n))| (t, if op == "avg" { v / n as f64 } else { v }))
                            .collect(),
                    )
                })
                .collect());
        }
        Expr::VectorSelector(v) => (v, LOOKBACK, "instant"),
        Expr::Call(f) if f.args.args.len() == 1 => {
            let Expr::MatrixSelector(m) = f.args.args[0].as_ref() else {
                return Err(Error::unsupported("expected a direct range selector"));
            };
            let func = f.func.name;
            window(func, &[(0, 1.0)])?;
            (
                &m.vs,
                m.range
                    .as_millis()
                    .try_into()
                    .map_err(|_| Error::invalid("range too large"))?,
                func,
            )
        }
        _ => {
            return Err(Error::unsupported(
                "expected vector selector, range function or aggregate",
            ));
        }
    };
    let offset = match vs.offset {
        Some(Offset::Pos(d)) => d.as_millis() as i128,
        Some(Offset::Neg(d)) => -(d.as_millis() as i128),
        None => 0,
    };
    if offset.abs() > i128::from(i64::MAX / MS) * 2 || !(1..=i64::MAX / MS * 2).contains(&width) {
        return Err(Error::invalid("invalid range or offset"));
    }
    let offset = offset as i64;
    let input = samples(
        db,
        vs,
        range.start - offset - width + 1,
        range.end - offset,
        cancel,
    )?;
    let mut res = Series::new();
    let mut remaining = MAX_RESULT;
    let mut work = 40_000_000usize;
    for (mut labels, values) in input {
        if !matches!(func, "instant" | "last_over_time") {
            labels.remove(NAME);
        }
        let mut points = vec![];
        let mut i = 0;
        let mut j = 0;
        for t in (range.start..=range.end).step_by(range.step as usize) {
            if cancel.is_cancelled() {
                return Err(Error::new("57014", "query cancelled"));
            }
            let at = t - offset;
            while i < values.len() && values[i].0 <= at - width {
                i += 1
            }
            j = j.max(i);
            while j < values.len() && values[j].0 <= at {
                j += 1
            }
            work = work
                .checked_sub(if func == "instant" { 1 } else { 1 + j - i })
                .ok_or_else(|| Error::limit("PromQL evaluation budget reached"))?;
            if let Some(x) = window(func, &values[i..j])? {
                remaining = remaining
                    .checked_sub(1)
                    .ok_or_else(|| Error::limit("too many result samples"))?;
                points.push((t, x))
            }
        }
        if !points.is_empty() && res.insert(labels, points).is_some() {
            return Err(Error::invalid("duplicate label set in result"));
        }
    }
    Ok(res)
}
fn result(points: Series, range: bool) -> J {
    let data=points.into_iter().map(|(metric,points)|if range{
        json!({"metric":metric,"values":points.into_iter().map(|(t,x)|sample(t,x)).collect::<Vec<_>>()})
    }else{
        json!({"metric":metric,"value":sample(points[0].0,points[0].1)})
    }).collect::<Vec<_>>();
    json!({"resultType":if range{"matrix"}else{"vector"},"result":data})
}
pub fn editor(
    db: &Database,
    s: &str,
    limit: usize,
    at: i64,
    cancel: &CancellationToken,
) -> Result<Output> {
    let r = Range::new(at.div_euclid(MS), at.div_euclid(MS), 1, false)?;
    let points = evaluate(db, &parse(s)?, r, cancel)?;
    let labels = points
        .keys()
        .flat_map(|m| m.keys())
        .cloned()
        .collect::<BTreeSet<_>>();
    let mut fields = vec![
        Field::new("time", Kind::Time),
        Field::new("value", Kind::F64),
    ];
    fields.extend(labels.iter().map(|k| Field::new(k.clone(), Kind::Text)));
    let mut data = Output::select(fields, vec![]);
    for (metric, p) in points {
        if data.rows.len() >= limit {
            data.truncated = true;
            break;
        }
        let mut row = vec![Value::Time(p[0].0 * MS), Value::Float(p[0].1)];
        row.extend(
            labels
                .iter()
                .map(|k| metric.get(k).cloned().map_or(Value::Null, Value::Text)),
        );
        data.rows.push(row)
    }
    Ok(data)
}
fn request(
    db: &Database,
    path: &str,
    p: &Params,
    now: i64,
    cancel: &CancellationToken,
) -> Result<J> {
    let get = |key: &str| p.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str());
    let require = |key: &str| get(key).ok_or_else(|| Error::invalid(format!("missing {key}")));
    let data = match path {
        "/query" | "/query_range" => {
            let r = if path == "/query_range" {
                Range::new(
                    millis(require("start")?)?,
                    millis(require("end")?)?,
                    step(require("step")?)?,
                    true,
                )?
            } else {
                let t = get("time")
                    .map(millis)
                    .transpose()?
                    .unwrap_or(now.div_euclid(MS));
                Range::new(t, t, 1, false)?
            };
            let query = parse(require("query")?)?;
            let points = evaluate(db, &query, r, cancel)?;
            result(points, r.range)
        }
        _ => {
            let start = get("start")
                .map(millis)
                .transpose()?
                .unwrap_or(i64::MIN / MS - 1);
            let end = get("end").map(millis).transpose()?.unwrap_or(i64::MAX / MS);
            if start > end {
                return Err(Error::invalid("invalid time range"));
            }
            let mut selectors = p
                .iter()
                .filter(|(k, _)| k == "match[]")
                .map(|(_, s)| s.as_str())
                .collect::<Vec<_>>();
            if selectors.len() > 16 {
                return Err(Error::limit("too many selectors"));
            }
            if selectors.is_empty() {
                if path == "/series" {
                    return Err(Error::invalid("missing match[] selector"));
                }
                selectors.push(r#"{__name__=~".+"}"#)
            }
            let mut sets = BTreeSet::new();
            for s in selectors {
                let Expr::VectorSelector(v) = parse(s)? else {
                    return Err(Error::invalid("expected series selector"));
                };
                sets.extend(samples(db, &v, start, end, cancel)?.into_keys());
                if sets.len() > MAX_RESULT {
                    return Err(Error::limit("too many series"));
                }
            }
            match path {
                "/series" => json!(sets),
                "/labels" => json!(sets.iter().flat_map(|m| m.keys()).collect::<BTreeSet<_>>()),
                _ => {
                    let label = path
                        .strip_prefix("/label/")
                        .and_then(|v| v.strip_suffix("/values"))
                        .ok_or_else(|| Error::invalid("unknown resource"))?;
                    if !valid_label(label, false) {
                        return Err(Error::invalid("invalid label name"));
                    }
                    json!(
                        sets.iter()
                            .filter_map(|m| m.get(label))
                            .collect::<BTreeSet<_>>()
                    )
                }
            }
        }
    };
    Ok(json!({"status":"success","data":data}))
}
async fn handle(
    State(app): State<App>,
    remote: Option<axum::Extension<crate::auth::Identity>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let result = async {
        let mut p: Params = serde_urlencoded::from_str(uri.query().unwrap_or_default())
            .map_err(|_| Error::invalid("invalid query parameters"))?;
        if !body.is_empty() {
            p.extend(
                serde_urlencoded::from_bytes::<Params>(&body)
                    .map_err(|_| Error::invalid("invalid form"))?,
            )
        }
        let name = p
            .iter()
            .find(|(k, _)| k == "db")
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| app.node.config.database.clone());
        let path = uri
            .path()
            .strip_prefix("/api/v1")
            .unwrap_or_default()
            .to_owned();
        series_query(&app, &headers, remote, move |s, id, cancel| {
            id.check(&name)?;
            request(s.database(&name)?, &path, &p, value::now(), &cancel)
        })
        .await
    }
    .await;
    match result {
        Ok(data) => Json(data).into_response(),
        Err(e) if e.status() == 400 || e.status() == 413 => {
            let (code, kind) = if e.code == "0A000" {
                (422, "execution")
            } else {
                (400, "bad_data")
            };
            (
                axum::http::StatusCode::from_u16(code).unwrap(),
                Json(json!({"status":"error","errorType":kind,"error":e.message})),
            )
                .into_response()
        }
        Err(e) => e.into_response(),
    }
}
pub fn routes() -> Router<App> {
    let mut r = Router::new();
    for path in [
        "query",
        "query_range",
        "labels",
        "label/{label}/values",
        "series",
    ] {
        r = r.route(&format!("/api/v1/{path}"), get(handle).post(handle))
    }
    r
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{engine::State as DbState, ingest};
    #[test]
    fn metric_labels_lookback_and_left_open_windows() -> Result<()> {
        let mut s = DbState::initial("lab");
        s.apply(
            &ingest::prepare(
                &s,
                "lab",
                include_str!("../tests/cluster/fixtures/readings.lp"),
                "s",
                0,
            )?,
            1,
        )?;
        let db = s.database("lab")?;
        let cancel = CancellationToken::new();
        let run = |path: &str, p: &[(&str, &str)]| {
            request(
                db,
                path,
                &p.iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                0,
                &cancel,
            )
        };
        let q = run(
            "/query_range",
            &[
                (
                    "query",
                    include_str!("../tests/cluster/fixtures/window.promql"),
                ),
                ("start", "1735689600"),
                ("end", "1735689660"),
                ("step", "30s"),
            ],
        )?;
        assert_eq!(
            q["data"]["result"],
            json!([{"metric":{"machine":"M7"},"values":[[1735689600,"20"],[1735689630,"21"],[1735689660,"23"]]}])
        );
        let q = run(
            "/query",
            &[
                (
                    "query",
                    r#"avg by (machine) (readings_temperature{machine=~"M[78]"})"#,
                ),
                ("time", "2025-01-01T00:01:00Z"),
            ],
        )?;
        assert_eq!(q["data"]["result"].as_array().unwrap().len(), 2);
        let q = run(
            "/query",
            &[("query", "readings_temperature"), ("time", "1735689960")],
        )?;
        assert_eq!(q["data"]["result"], json!([]));
        assert_eq!(run("/labels", &[])?["data"], json!(["__name__", "machine"]));
        assert_eq!(
            run(
                "/label/machine/values",
                &[("match[]", "readings_temperature")]
            )?["data"],
            json!(["M7", "M8"])
        );
        Ok(())
    }
}
