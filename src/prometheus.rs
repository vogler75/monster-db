//! Prometheus's read-only v1 API over numeric columns of registered
//! measurements. PromQL has millisecond samples and left-open range selectors.
use crate::{
    engine::Database,
    error::{Error, Result},
    server::{App, Caller, Logged, series_query},
    value::{self, Field, Kind, Output, Value},
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{OriginalUri, State},
    response::{IntoResponse, Response},
    routing::get,
};
use promql_parser::{
    label::MatchOp,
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
mod fusion;
use fusion::{discovery, evaluate};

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
fn result(points: Series, range: bool) -> J {
    let data=points.into_iter().map(|(metric,points)|if range{
        json!({"metric":metric,"values":points.into_iter().map(|(t,x)|sample(t,x)).collect::<Vec<_>>()})
    }else{
        json!({"metric":metric,"value":sample(points[0].0,points[0].1)})
    }).collect::<Vec<_>>();
    json!({"resultType":if range{"matrix"}else{"vector"},"result":data})
}
pub async fn editor(
    db: &Database,
    s: &str,
    limit: usize,
    at: i64,
    cancel: &CancellationToken,
) -> Result<Output> {
    let r = Range::new(at.div_euclid(MS), at.div_euclid(MS), 1, false)?;
    let points = evaluate(db, &parse(s)?, r, cancel).await?;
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
async fn request(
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
            let points = evaluate(db, &query, r, cancel).await?;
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
                sets.extend(discovery(db, &v, start, end, cancel).await?);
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
    caller: Caller,
    OriginalUri(uri): OriginalUri,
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
        // Lookups of series and labels are not queries.
        let logged = matches!(path.as_str(), "/query" | "/query_range")
            .then(|| p.iter().find(|(k, _)| k == "query"))
            .flatten()
            .map(|(_, text)| Logged {
                language: "PROMQL",
                database: name.clone(),
                text: text.clone(),
            });
        series_query(&app, caller, logged, move |s, id, cancel| {
            id.check(&name)?;
            let data = tokio::runtime::Handle::current().block_on(request(
                s.database(&name)?,
                &path,
                &p,
                value::now(),
                &cancel,
            ))?;
            let samples = data["data"]["result"].as_array().map_or(0, |series| {
                series
                    .iter()
                    .map(|s| s["values"].as_array().map_or(1, Vec::len))
                    .sum()
            });
            Ok((data, samples))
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
    fn fixture() -> Result<DbState> {
        let mut s = DbState::initial("lab");
        s.apply(&ingest::prepare(&s,"lab",
            "meter,site=a pulse=99.0 -1000001\nmeter,site=a pulse=3.0 -1\nmeter,site=a pulse=1.0 0\nmeter,site=a pulse=4.0 900000\nmeter,site=a pulse=4.0 1000000000\nmeter,site=a pulse=2.0 2000000000\nmeter,site=b,rack=x pulse=8.0 2000000000\nother,site=a pulse=7.0 2000000000",
            "ns",0)?,1)?;
        Ok(s)
    }

    #[tokio::test]
    async fn ranges_and_counter_resets() -> Result<()> {
        let state = fixture()?;
        let db = state.database("lab")?;
        let cancel = CancellationToken::new();
        let now = Range::new(2000, 2000, 1, false)?;
        for (f, want) in [
            ("sum_over_time", 10.),
            ("count_over_time", 3.),
            ("avg_over_time", 10. / 3.),
            ("min_over_time", 2.),
            ("max_over_time", 4.),
            ("last_over_time", 2.),
            ("present_over_time", 1.),
            ("stddev_over_time", (8.0f64 / 9.).sqrt()),
            ("stdvar_over_time", 8. / 9.),
            ("changes", 1.),
            ("resets", 1.),
            ("irate", 2.),
            ("idelta", -2.),
        ] {
            let q = parse(&format!(r#"{f}(meter_pulse{{site="a"}}[2001ms])"#))?;
            let r = evaluate(db, &q, now, &cancel).await?;
            assert_eq!(r.len(), 1, "{f}");
            let (labels, p) = r.first_key_value().unwrap();
            assert_eq!(labels.contains_key(NAME), f == "last_over_time");
            assert!((p[0].1 - want).abs() < 1e-10, "{f}: {p:?}");
        }
        let r = evaluate(db, &parse("idelta(meter_pulse[1s])")?, now, &cancel).await?;
        assert!(r.is_empty());
        let r = evaluate(
            db,
            &parse(r#"sum_over_time(meter_pulse{site="a"}[2s])"#)?,
            Range::new(0, 2000, 1000, true)?,
            &cancel,
        )
        .await?;
        assert_eq!(
            r.values().next().unwrap(),
            &[(0, 106.), (1000, 110.), (2000, 6.)]
        );
        let r = evaluate(
            db,
            &parse(r#"meter_pulse{site="a"}"#)?,
            Range::new(-2, 0, 1, true)?,
            &cancel,
        )
        .await?;
        assert_eq!(r.values().next().unwrap(), &[(-2, 99.), (-1, 3.), (0, 4.)]);
        Ok(())
    }

    #[tokio::test]
    async fn grouping_offsets_labels_and_collisions() -> Result<()> {
        let state = fixture()?;
        let db = state.database("lab")?;
        let cancel = CancellationToken::new();
        let now = Range::new(2000, 2000, 1, false)?;
        for (q, want) in [
            ("sum without (site,rack) (meter_pulse)", 10.),
            ("avg(sum by (site) (meter_pulse))", 5.),
            ("max(meter_pulse)", 8.),
            ("min(meter_pulse)", 2.),
            ("group(meter_pulse)", 1.),
            (r#"sum(meter_pulse{rack="",site!~"b"})"#, 2.),
            (r#"sum(meter_pulse{rack!="",site=~"a|b"})"#, 8.),
            (r#"sum(meter_pulse{site="a"} offset 1s)"#, 4.),
            (r#"count({__name__=~".+_pulse"})"#, 3.),
            (r#"sum(meter_pulse{missing!~".+"} offset -1s)"#, 10.),
        ] {
            let r = evaluate(db, &parse(q)?, now, &cancel).await?;
            assert_eq!(r[&Labels::new()], [(2000, want)], "{q}");
        }
        let q = parse(r#"sum(avg_over_time({__name__=~".+_pulse"}[2s]))"#)?;
        assert!(
            evaluate(db, &q, now, &cancel)
                .await
                .unwrap_err()
                .message
                .contains("duplicate label")
        );
        let q = parse("meter_pulse")?;
        cancel.cancel();
        assert_eq!(
            evaluate(db, &q, now, &cancel).await.unwrap_err().code,
            "57014"
        );
        Ok(())
    }

    #[tokio::test]
    async fn metric_labels_lookback_and_left_open_windows() -> Result<()> {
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
        let run = async |path: &str, p: &[(&str, &str)]| {
            request(
                db,
                path,
                &p.iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                0,
                &cancel,
            )
            .await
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
        )
        .await?;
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
        )
        .await?;
        assert_eq!(q["data"]["result"].as_array().unwrap().len(), 2);
        let q = run(
            "/query",
            &[("query", "readings_temperature"), ("time", "1735689960")],
        )
        .await?;
        assert_eq!(q["data"]["result"], json!([]));
        assert_eq!(
            run("/labels", &[]).await?["data"],
            json!(["__name__", "machine"])
        );
        assert_eq!(
            run(
                "/label/machine/values",
                &[("match[]", "readings_temperature")]
            )
            .await?["data"],
            json!(["M7", "M8"])
        );
        Ok(())
    }
}
