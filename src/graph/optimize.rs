//! A semantics-preserving shortcut for selector SQL. Only a full parsed
//! statement match permits interval union and candidate pruning. All other
//! SQL keeps ordinary bag semantics and every user predicate.
use super::{
    resolve::{Selector, Time},
    templates::Path,
    topology::Window,
    *,
};
use crate::sql::syntax;
use serde_json::json;
use sqlparser::ast::{Query, Select, SelectItem, SetExpr, Statement, TableFactor};

pub struct Selection {
    inputs: Vec<Selector>,
    time: Time,
    all: bool,
    kind: Option<Kind>,
    unit: Option<String>,
    ids: BTreeSet<String>,
    guards: Vec<(String, bool)>,
}
fn select(q: &Query) -> Option<&Select> {
    if let SetExpr::Select(v) = q.body.as_ref() {
        Some(v)
    } else {
        None
    }
}
pub fn detect(db: &Database, stmt: &Statement, args: &[(Kind, Value)]) -> Option<Selection> {
    let statement = if let Statement::Explain { statement, .. } = stmt {
        statement.as_ref()
    } else {
        stmt
    };
    let Statement::Query(q) = statement else {
        return None;
    };
    let with = q.with.as_ref()?;
    if args.len() < 3 || with.cte_tables.first()?.alias.name.value != "path_0" {
        return None;
    }
    let mut inputs = vec![];
    let mut guards = vec![];
    let mut paths = vec![];
    let mut all = false;
    for c in &with.cte_tables {
        if c.alias.name.value == "combined_1" {
            all = true
        }
        if !c.alias.name.value.starts_with("path_") {
            continue;
        }
        if paths.len() >= 16 {
            return None;
        }
        let (Kind::Text, Value::Text(root)) = args.get(inputs.len())? else {
            return None;
        };
        let factor = &select(&c.query)?.from.first()?.relation;
        let (p, _) = pattern::Pattern::from_factor(factor).ok()??;
        let (s, leaf) = p.candidate(root);
        let d = db.graph(&s.graph_id).ok()?;
        p.schema(db, d).ok()?;
        // Verify the guard against the execution snapshot on the graph
        // worker. Parsing and Describe must stay free of topology reads.
        let guard = p.snapshot?;
        let hex = guard.strip_prefix("__mdb_at_")?;
        if hex.len() != 32 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        paths.push(Path::new(guard.clone(), &s, d, leaf).ok()?);
        inputs.push(s);
        guards.push((guard, leaf));
    }
    let rest = args.get(inputs.len()..)?;
    let [
        (Kind::Time, Value::Time(lo)),
        (Kind::Time, Value::Time(hi)),
        tail @ ..,
    ] = rest
    else {
        return None;
    };
    let span = Window::new(*lo, *hi).ok()?;
    let (frozen, tail) = match tail {
        [(Kind::Time, Value::Time(t)), other @ ..] => (Some(*t), other),
        _ => (None, tail),
    };
    let time = Time {
        samples: Some(span),
        membership: if let Some(t) = frozen {
            Window::at(t).ok()?
        } else {
            span
        },
        frozen,
    };
    let mut options = json!({});
    let outer = select(q)?;
    let mut from = &outer.from.first()?.relation;
    if let TableFactor::Derived { subquery, .. } = from {
        from = &select(subquery)?.from.first()?.relation;
        options["aggregate"] = json!("LATEST");
    } else if let SelectItem::ExprWithAlias { expr, .. } = outer.projection.first()? {
        let (_, v) = syntax::function(expr)?;
        options["bucket"] = json!(syntax::string(v.first()?)?);
        let SelectItem::ExprWithAlias { expr, .. } = outer.projection.last()? else {
            return None;
        };
        options["aggregate"] = json!(syntax::function(expr)?.0.to_ascii_uppercase());
    } else {
        options["aggregate"] = json!("RAW");
    }
    let TableFactor::Table { name, .. } = from else {
        return None;
    };
    let relation = name.0.last()?.as_ident().map(syntax::ident)?;
    let devices = outer.projection.len() == 1;
    let kind = samples::table_kind(&relation);
    let table = kind.map(|_| relation.as_str());
    let remaining = tail
        .iter()
        .map(|(k, v)| if *k == Kind::Text { v.text() } else { None })
        .collect::<Option<Vec<_>>>()?;
    for unit in 0..=usize::from(!remaining.is_empty()) {
        if unit == 1 {
            options["unit"] = json!(remaining[0])
        }
        let picked = &remaining[unit..];
        if picked.len() > 128 {
            continue;
        }
        options["signalIds"] = json!(picked);
        let t = templates::build(&paths, all, devices, time, table, &options).ok()?;
        let expected = syntax::one(t["statement"].as_str()?).ok()?;
        if expected.statement()? == statement {
            return Some(Selection {
                inputs,
                all,
                time,
                kind,
                guards,
                unit: options["unit"].as_str().map(str::to_owned),
                ids: picked.iter().map(|v| v.to_string()).collect(),
            });
        }
    }
    None
}

pub type Intervals = BTreeMap<String, Vec<Window>>;
impl Selection {
    pub fn bind(
        self,
        db: &Database,
        r: &edits::Registry,
        metrics: &mut Vec<String>,
    ) -> Result<(String, Intervals)> {
        let mut selected = resolve::intervals(
            db,
            r,
            &self.inputs,
            self.time,
            self.all,
            &self.guards,
            metrics,
        )?;
        if let Some(kind) = self.kind {
            selected.retain(|id, _| {
                r.signals.get(id).is_some_and(|s| {
                    s.kind == kind
                        && self.unit.as_ref().is_none_or(|u| s.unit == *u)
                        && (self.ids.is_empty() || self.ids.contains(id))
                })
            });
        }
        let n = selected.values().map(Vec::len).sum::<usize>();
        if n > MAX_MATCHES
            || selected
                .iter()
                .map(|(id, v)| v.len() * (id.len() + 128))
                .sum::<usize>()
                > MAX_BYTES
        {
            return Err(Error::limit("membership result limit exceeded"));
        }
        metrics.push(format!(
            "GraphMembership: combine={}, selected_signals={}, intervals={}, membership={}",
            if self.all { "ALL" } else { "ANY" },
            selected.len(),
            n,
            if self.time.frozen.is_some() {
                "frozen"
            } else {
                "at_sample_time"
            }
        ));
        let dirs = self
            .inputs
            .iter()
            .map(|s| format!("{:?}{}", s.direction, s.depth()).to_lowercase())
            .collect::<Vec<_>>()
            .join("_");
        let label = format!(
            "__mdb_graph_{dirs}_signals_{}_intervals_{n}",
            selected.len()
        );
        Ok((label, selected))
    }
}
