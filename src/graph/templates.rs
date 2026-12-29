//! Render executable SQL from authorized selectors. Values stay in the
//! parameter list. Only quoted catalog identifiers and checked options are
//! inserted into SQL. No page of discovered IDs is used as a filter.
use super::{
    resolve::{Selector, Time},
    topology::Direction,
    *,
};
use crate::value::timestamp;
use serde_json::{Value as J, json};
pub struct Path {
    id: String,
    snapshot: String,
    before: String,
    after: String,
    dated: bool,
}
impl Path {
    pub fn new(snapshot: String, s: &Selector, d: &Definition, direct: bool) -> Result<Self> {
        let p = &d.projection;
        let v = ident(&p.vertex.label);
        let id = ident(&p.vertex.key);
        if !p.vertex.properties.contains(&"signal_id".into())
            || !p.vertex.properties.contains(&p.vertex.key)
        {
            return Err(Error::invalid(
                "to resolve measurements project signal_id and the vertex key",
            ));
        }
        let edge = ident(&p.edge.label);
        let mut kinds = vec![];
        for k in &s.edge_kinds {
            validate_name(k)?;
            kinds.push(literal(k))
        }
        let condition = if kinds.is_empty() {
            String::new()
        } else {
            if !p.edge.properties.contains(&"kind".into()) {
                return Err(Error::invalid("project kind to filter edge kinds"));
            }
            format!(" WHERE e.kind IN ({})", kinds.join(", "))
        };
        let (left, right) = match s.direction {
            Direction::Out => ("-", "->"),
            Direction::In => ("<-", "-"),
            Direction::Both => ("-", "-"),
        };
        let dated = if direct {
            d.managed()
        } else {
            p.edge.properties.contains(&"valid_from".into())
        };
        let (walk, root, cols) = if direct {
            (
                format!("(s IS {v})"),
                "s",
                if dated {
                    ", s.valid_from AS lo, s.valid_to AS hi"
                } else {
                    ""
                },
            )
        } else {
            (
                format!(
                    "(r IS {v}){left}[e IS {edge}{condition}]{right}{{1,{}}}(s IS {v})",
                    s.depth()
                ),
                "r",
                if dated {
                    ", max(e.valid_from) AS lo, min(e.valid_to) AS hi"
                } else {
                    ""
                },
            )
        };
        let filter = if direct {
            String::new()
        } else {
            format!(" AND s.{id} <> r.{id}")
        };
        Ok(Self {
            id: s.node_id.clone(),
            snapshot,
            dated,
            before: format!(
                "GRAPH_TABLE ({}\n      MATCH {walk}\n      WHERE {root}.{id} = ",
                ident(d.name())
            ),
            after: format!("{filter}\n      COLUMNS (s.signal_id AS sid{cols})\n    )"),
        })
    }
}
#[derive(Default)]
struct Params(Vec<J>);
impl Params {
    fn push(&mut self, ty: Kind, v: &str) -> String {
        let name = format!("${}", self.0.len() + 1);
        self.0
            .push(json!({"name":name,"dataType":ty.api(),"value":v}));
        name
    }
    fn instant(&mut self, t: i64) -> String {
        format!(
            "CAST({} AS TIMESTAMPTZ)",
            self.push(Kind::Time, &timestamp(t))
        )
    }
}
pub fn build(
    paths: &[Path],
    all: bool,
    devices: bool,
    time: Time,
    table: Option<&str>,
    a: &J,
) -> Result<J> {
    let mut params = Params::default();
    let roots = paths
        .iter()
        .map(|p| params.push(Kind::Text, &p.id))
        .collect::<Vec<_>>();
    let range = time.samples.unwrap_or(time.membership);
    let start = params.instant(range.lo);
    let end = params.instant(range.hi);
    let frozen = time.frozen.map(|t| params.instant(t));
    let mut ctes = vec![];
    for (i, p) in paths.iter().enumerate() {
        let alias = &p.snapshot;
        let pattern = format!("{}{}{}", p.before, roots[i], p.after);
        let mut valid = "sid IS NOT NULL".to_owned();
        let bounds = if p.dated {
            if let Some(t) = &frozen {
                valid.push_str(&format!(" AND lo <= {t} AND (hi IS NULL OR {t} < hi)"));
                format!("{start} AS lo, {end} AS hi")
            } else {
                valid.push_str(&format!(
                    " AND lo < {end} AND (hi IS NULL OR (lo < hi AND {start} < hi))"
                ));
                format!("greatest(lo, {start}) AS lo, least(coalesce(hi, {end}), {end}) AS hi")
            }
        } else {
            format!("{start} AS lo, {end} AS hi")
        };
        ctes.push(format!("path_{i} AS (\n  SELECT DISTINCT sid, {bounds}\n  FROM {pattern} AS {alias}\n  WHERE {valid}\n)"));
    }
    let members = if all && paths.len() > 1 {
        let mut q = String::from("SELECT sid, lo, hi FROM path_0");
        for i in 1..paths.len() {
            let prev = format!("combined_{i}");
            ctes.push(format!("{prev} AS (\n  {q}\n)"));
            q = format!(
                "SELECT DISTINCT a.sid, greatest(a.lo, b.lo) AS lo, least(a.hi, b.hi) AS hi\n  FROM {prev} a JOIN path_{i} b ON a.sid = b.sid AND a.lo < b.hi AND b.lo < a.hi"
            );
        }
        q
    } else {
        (0..paths.len())
            .map(|i| format!("SELECT sid, lo, hi FROM path_{i}"))
            .collect::<Vec<_>>()
            .join("\n  UNION ALL\n  ")
    };
    ctes.push(format!("members AS (\n  {members}\n)"));
    let mut sql = format!("WITH {}\n", ctes.join(",\n"));
    let mut kind = "INVENTORY";
    let mut ty = None;
    let mut agg = None;
    if let Some(name) = table {
        kind = "SAMPLES";
        let k = samples::table_kind(name).ok_or_else(|| Error::invalid("unknown signal type"))?;
        ty = Some(k.api());
        let op = a["aggregate"]
            .as_str()
            .unwrap_or(if k.numeric() { "AVG" } else { "RAW" });
        agg = Some(op);
        let mut predicate = format!("p.time >= {start} AND p.time < {end}");
        if let Some(unit) = a["unit"].as_str() {
            predicate.push_str(&format!(" AND p.unit = {}", params.push(Kind::Text, unit)))
        }
        if let Some(ids) = a["signalIds"].as_array()
            && !ids.is_empty()
        {
            if ids.len() > 128 {
                return Err(Error::limit("at most 128 individual signals"));
            }
            let values = ids
                .iter()
                .map(|i| {
                    i.as_str()
                        .map(|s| params.push(Kind::Text, s))
                        .ok_or_else(|| Error::invalid("expected signal ID"))
                })
                .collect::<Result<Vec<_>>>()?;
            predicate.push_str(&format!(" AND p.signal_id IN ({})", values.join(", ")));
        }
        let from = format!(
            "FROM monsterdb.{name} AS p\nWHERE {predicate}\n  AND EXISTS (SELECT 1 FROM members m WHERE m.sid = p.signal_id\n              AND m.lo <= p.time AND p.time < m.hi)"
        );
        match op {
            "RAW" => sql.push_str(&format!(
                "SELECT p.time, p.signal_id, p.series_key, p.device_id, p.unit, p.value\n\
                {from}\nORDER BY p.time, p.signal_id, p.series_key"
            )),
            "LATEST" => sql.push_str(&format!(
                "SELECT time, signal_id, series_key, device_id, unit, value\n\
                FROM (SELECT p.*, row_number() OVER (PARTITION BY p.signal_id, p.series_key \
                ORDER BY p.time DESC) AS pos\n{from}) points\nWHERE pos = 1 ORDER BY signal_id, series_key"
            )),
            "COUNT" | "AVG" | "SUM" | "MIN" | "MAX" => {
                if op != "COUNT" && !k.numeric() {
                    return Err(Error::invalid("numeric aggregation requires numeric signals"));
                }
                let bucket = a["bucket"].as_str().unwrap_or("1 minute");
                if !matches!(
                    bucket,
                    "1 second" | "10 seconds" | "30 seconds" | "1 minute" | "5 minutes"
                        | "15 minutes" | "30 minutes" | "1 hour" | "1 day"
                ) {
                    return Err(Error::invalid("unsupported chart bucket"));
                }
                let group = format!("time_bucket('{bucket}', p.time)");
                sql.push_str(&format!(
                    "SELECT {group} AS time, p.signal_id, p.series_key, p.unit,\n       \
                    count(p.value) AS samples, {op}(p.value) AS value\n{from}\n\
                    GROUP BY {group}, p.signal_id, p.series_key, p.unit\nORDER BY 1, 2, 3"
                ));
            }
            _ => return Err(Error::invalid("unknown signal aggregation")),
        }
    } else {
        let (projection, join, order) = if devices {
            (
                "b.device_id",
                "JOIN",
                "WHERE b.device_id IS NOT NULL\nORDER BY b.device_id",
            )
        } else {
            (
                "s.signal_id, s.name, s.quantity, s.unit, s.value_type, b.device_id, b.binding_id, b.status",
                "LEFT JOIN",
                "ORDER BY s.signal_id, b.device_id",
            )
        };
        sql.push_str(&format!("SELECT DISTINCT {projection}\nFROM members m JOIN monsterdb.signals s ON m.sid = s.signal_id\n{join} monsterdb.signal_bindings b ON b.signal_id = s.signal_id\n  AND b.valid_from < m.hi AND (b.valid_to IS NULL OR m.lo < b.valid_to)\n{order}"));
    }
    Ok(json!({
        "kind":kind, "valueType":ty, "sampleRelation":table,
        "aggregate":agg, "statement":sql, "parameters":params.0
    }))
}
