//! Lower short, fixed-length patterns to ordinary DataFusion joins.
//!
//! Only the aliases and columns needed by COLUMNS survive. Filter each
//! element before the joins. Literal and bound values never become SQL.
//! Correlated predicates, large joins and repetitions use the guarded walk.
use super::*;
use crate::sql::query::{df_error, typed};
use datafusion::{
    catalog::{TableProvider, view::ViewTable},
    datasource::provider_as_source,
    logical_expr::{JoinType, LogicalPlanBuilder},
    prelude::col,
};
use std::sync::Arc;

struct Inputs<'a> {
    pattern: &'a Pattern,
    params: Vec<Value>,
    columns: &'a [Column],
    bytes: usize,
    work: usize,
    width: usize,
}

fn name(i: usize) -> String {
    format!("p_{i}")
}
fn key(i: usize) -> String {
    format!("k_{i}")
}
fn src(i: usize) -> String {
    format!("src_{i}")
}
fn dst(i: usize) -> String {
    format!("dst_{i}")
}
impl Inputs<'_> {
    fn scan(
        &mut self,
        g: &Topology,
        item: &ElementVar,
        pos: usize,
        edge: Option<Direction>,
    ) -> Result<LogicalPlanBuilder> {
        let mut cols = if edge.is_some() {
            vec![
                Column::new(src(pos), Kind::Text, Role::Attribute),
                Column::new(dst(pos), Kind::Text, Role::Attribute),
            ]
        } else {
            vec![Column::new(key(pos), Kind::Text, Role::Attribute)]
        };
        let mut props = Vec::new();
        for (i, p) in self.pattern.outputs.iter().enumerate() {
            if p.prop.var == item.var {
                props.push(p.prop.name.as_str());
                cols.push(Column::new(name(i), self.columns[i].kind, Role::Attribute));
            }
        }
        let mut tests = item.tests.iter().collect::<Vec<_>>();
        tests.extend(self.pattern.tests.iter().filter(|t| t.left.var == item.var));
        let mut rows = Vec::new();
        let mut widest = 0;
        let mut add = |id: &str, other: Option<&str>, get: &dyn Fn(&str) -> Value| -> Result<()> {
            step(&mut self.work)?;
            for test in &tests {
                if !passes(std::slice::from_ref(test), &self.params, |p| get(&p.name))? {
                    return Ok(());
                }
            }
            let mut row = vec![Value::Text(id.into())];
            if let Some(other) = other {
                row.push(Value::Text(other.into()))
            }
            row.extend(props.iter().map(|s| get(s)));
            let width = row.iter().map(|v| v.bytes() + 32).sum::<usize>();
            self.bytes += width;
            if self.bytes > MAX_BYTES {
                return Err(Error::limit("graph join inputs exceed memory limit"));
            }
            widest = widest.max(width);
            rows.push(row);
            Ok(())
        };
        if let Some(dir) = edge {
            for link in g.links.values() {
                if dir != Direction::In {
                    add(&link.src, Some(&link.dst), &|k| link.get(k))?
                }
                if dir == Direction::In || dir == Direction::Both && link.src != link.dst {
                    add(&link.dst, Some(&link.src), &|k| link.get(k))?;
                }
            }
        } else {
            for node in g.nodes.values() {
                add(&node.id, None, &|k| node.get(k))?;
            }
        }
        self.width += widest;
        let relation = if edge.is_some() { "edge" } else { "vertex" };
        let provider = sql::memory(&cols, &rows)?;
        LogicalPlanBuilder::scan(
            format!("{relation}_{pos}"),
            provider_as_source(provider),
            None,
        )
        .map_err(df_error)
    }
}

impl Pattern {
    /// Conservative upper bound, including any prefix, for the number of
    /// rows a fixed join could produce. Never rely on a wrapping product.
    fn fixed_bound(&self, g: &Topology) -> Option<usize> {
        if self.hops.is_empty()
            || self.hops.len() > 4
            || self.hops.iter().any(|h| h.repeated)
            || self
                .tests
                .iter()
                .any(|t| matches!(&t.right,Operand::Prop(p) if p.var!=t.left.var))
        {
            return None;
        }
        let mut bound = 1usize;
        for (i, hop) in self.hops.iter().enumerate() {
            let size = if i == 0 {
                g.links.len() * (if hop.dir == Direction::Both { 2 } else { 1 })
            } else {
                let mut degree = BTreeMap::<&str, usize>::new();
                for l in g.links.values() {
                    if hop.dir != Direction::In {
                        *degree.entry(&l.src).or_default() += 1;
                    }
                    if hop.dir != Direction::Out {
                        *degree.entry(&l.dst).or_default() += 1;
                    }
                }
                degree.into_values().max().unwrap_or(1)
            };
            bound = bound.saturating_mul(size);
            if bound > MAX_MATCHES {
                return None;
            }
        }
        Some(bound)
    }
    pub(crate) fn fixed(
        &self,
        g: &Topology,
        params: &[Expr],
        cols: &[Column],
        remaining: &mut usize,
        metrics: &mut Vec<String>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        let start = std::time::Instant::now();
        let Some(bound) = self.fixed_bound(g) else {
            return Ok(None);
        };
        let mut input = Inputs {
            pattern: self,
            columns: cols,
            params: params.iter().map(param).collect::<Result<_>>()?,
            bytes: 0,
            work: 0,
            width: 0,
        };
        let mut plan = input.scan(g, &self.first, 0, None)?;
        for (i, hop) in self.hops.iter().enumerate() {
            let edges = input
                .scan(g, &hop.edge, i, Some(hop.dir))?
                .build()
                .map_err(df_error)?;
            let nodes = input
                .scan(g, &hop.to, i + 1, None)?
                .build()
                .map_err(df_error)?;
            plan = plan
                .join(edges, JoinType::Inner, (vec![key(i)], vec![src(i)]), None)
                .and_then(|b| {
                    b.join(
                        nodes,
                        JoinType::Inner,
                        (vec![dst(i)], vec![key(i + 1)]),
                        None,
                    )
                })
                .map_err(df_error)?;
        }
        if bound.saturating_mul(input.width) > *remaining || input.bytes > *remaining {
            return Ok(None);
        }
        *remaining -= input.bytes;
        let plan = plan
            .project((0..cols.len()).map(|i| col(name(i))))
            .and_then(LogicalPlanBuilder::build)
            .map_err(df_error)?;
        let direction = self
            .hops
            .iter()
            .map(|h| format!("{:?}", h.dir))
            .collect::<Vec<_>>()
            .join("/");
        metrics.push(format!("GraphJoin: direction={direction}, max_depth={}, vertices={}, edges={}, joins={}, input_bytes={}, bound={}, build_us={}",
            self.hops.len(),g.nodes.len(),g.links.len(),self.hops.len()*2,input.bytes,bound,start.elapsed().as_micros()));
        Ok(Some(Arc::new(ViewTable::new(typed(plan, cols)?, None))))
    }
}
