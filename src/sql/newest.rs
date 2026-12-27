//! `ORDER BY time LIMIT n` over anything built from time series.
//!
//! A sort normally reads every row of its input. For the newest or oldest rows
//! it is enough to read a window at that end of the series: if the window
//! already fills the limit, no row outside can be part of the result. This also
//! holds with filters, joins, views and unions above the scan, because they
//! only drop or repeat rows and never change their time. A window that returns
//! too few rows grows until it covers the series.
use super::{joined::Joined, provider::Source};
use crate::{
    error::{Error, Result},
    table::{Filter, Table},
};
use datafusion::{
    common::{
        Column, JoinType, Result as DfResult, ScalarValue,
        tree_node::{Transformed, TreeNode},
    },
    datasource::source_as_provider,
    logical_expr::{
        Expr, LogicalPlan, Operator, TableScan, lit,
        logical_plan::{Distinct, FetchType, Filter as Where, SkipType},
    },
    prelude::SessionContext,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Rows of the series in the first window. Tests use small tables.
const FIRST: usize = if cfg!(test) { 2 } else { 1024 };
/// Each window holds this many times the rows of the one before, so all
/// repeated reads together stay small next to the last one.
const GROWTH: usize = 16;
const MAX_LIMIT: usize = 65536;

/// One scan whose time column orders the result.
#[derive(Clone)]
struct Series {
    /// Child positions from the root of the plan.
    path: Vec<usize>,
    time: Column,
    table: Table,
    start: i64,
    end: i64,
}
pub(super) struct Newest {
    plan: LogicalPlan,
    series: Vec<Series>,
    ascending: bool,
    need: usize,
    /// Rows of a complete result.
    pub rows: usize,
}

struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release)
    }
}

impl Newest {
    pub(super) fn find(ctx: &SessionContext, plan: &LogicalPlan) -> Option<Self> {
        // Optimized filters are next to their scan and compare plain values.
        let plan = ctx.state().optimize(plan).ok()?;
        let mut node = &plan;
        let mut path = vec![];
        let mut limit = None;
        let sort = loop {
            match node {
                LogicalPlan::Projection(p) => node = &p.input,
                LogicalPlan::SubqueryAlias(a) => node = &a.input,
                LogicalPlan::Limit(l) if limit.is_none() => {
                    let SkipType::Literal(skip) = l.get_skip_type().ok()? else {
                        return None;
                    };
                    let FetchType::Literal(fetch) = l.get_fetch_type().ok()? else {
                        return None;
                    };
                    limit = Some((skip, fetch));
                    node = &l.input;
                }
                LogicalPlan::Sort(s) => break s,
                _ => return None,
            }
            path.push(0);
        };
        let fetch = sort.fetch.filter(|n| (1..=MAX_LIMIT).contains(n))?;
        let (skip, shown) = limit.unwrap_or((0, None));
        let rows = fetch.checked_sub(skip)?.min(shown.unwrap_or(usize::MAX));
        if rows == 0 {
            return None;
        }
        let first = sort.expr.first()?;
        let Expr::Column(c) = &first.expr else {
            return None;
        };
        let column = sort.input.schema().index_of_column(c).ok()?;
        path.push(0);
        let mut series = vec![];
        trace(&sort.input, column, first.asc, &mut path, &mut series)?;
        Some(Self {
            series,
            ascending: first.asc,
            need: fetch.max(FIRST),
            rows,
            plan,
        })
    }

    /// The plan restricted to the next window, or nothing if only the whole
    /// series is left.
    pub(super) async fn window(&mut self) -> Result<Option<LogicalPlan>> {
        let (series, ascending, need) = (self.series.clone(), self.ascending, self.need);
        self.need = need.saturating_mul(GROWTH);
        let cancel = Cancel(Arc::default());
        let cancelled = cancel.0.clone();
        // Every source gets the same bound. One source with enough rows is
        // sufficient, so the narrowest window wins.
        let bound = tokio::task::spawn_blocking(move || {
            let mut best = None;
            for s in &series {
                let cancelled = || cancelled.load(Ordering::Acquire);
                if let Some(t) = s.bound(need, ascending, cancelled)? {
                    best = Some(match best {
                        None => t,
                        Some(b) if ascending => t.min(b),
                        Some(b) => t.max(b),
                    });
                }
            }
            Ok::<_, Error>(best)
        })
        .await
        .map_err(Error::internal)??;
        let Some(bound) = bound else { return Ok(None) };
        let scans = self
            .series
            .iter()
            .map(|s| (s.path.as_slice(), &s.time))
            .collect::<Vec<_>>();
        narrow(self.plan.clone(), &scans, bound, ascending)
            .map(Some)
            .map_err(super::query::df_error)
    }
}

impl Series {
    fn bound(
        &self,
        need: usize,
        ascending: bool,
        cancelled: impl Fn() -> bool,
    ) -> Result<Option<i64>> {
        // Most of the series would be read twice.
        if need as u64 > self.table.rows / 2 {
            return Ok(None);
        }
        let mut f = Filter {
            start: self.start,
            end: self.end,
            ..Filter::default()
        };
        self.table
            .bound_time_scan(&mut f, need, ascending, cancelled)?;
        Ok(if ascending {
            (f.end < self.end).then_some(f.end)
        } else {
            (f.start > self.start).then_some(f.start)
        })
    }
    fn new(scan: &TableScan, column: usize, path: &[usize]) -> Option<Self> {
        if scan.fetch.is_some() || scan.skip.is_some() {
            return None;
        }
        let provider = source_as_provider(&scan.source).ok()?;
        let joined = provider.downcast_ref::<Joined>();
        let source = match joined {
            Some(j) => j.source(),
            None => provider.downcast_ref::<Source>()?,
        };
        let time = Column::from(scan.projected_schema.qualified_field(column));
        let table = source.table().clone();
        table.schema.time()?;
        if source.column(joined, &time.name) != table.schema.time() {
            return None;
        }
        let (mut start, mut end) = (i64::MIN, i64::MAX);
        for f in &scan.filters {
            if let Expr::BinaryExpr(e) = f
                && let (
                    Expr::Column(c),
                    Expr::Literal(ScalarValue::TimestampNanosecond(Some(t), _), _),
                ) = (e.left.as_ref(), e.right.as_ref())
                && c.name == time.name
            {
                // Inclusive bounds may keep one instant too many. The filter
                // itself stays in the plan.
                match e.op {
                    Operator::Gt | Operator::GtEq => start = start.max(*t),
                    Operator::Lt | Operator::LtEq => end = end.min(*t),
                    Operator::Eq => {
                        start = start.max(*t);
                        end = end.min(*t);
                    }
                    _ => (),
                }
            }
        }
        Some(Self {
            path: path.to_vec(),
            time,
            table,
            start,
            end,
        })
    }
}

/// Follow an output column down to the time column of every scan it comes
/// from. Only passes nodes for which the rows of a time window depend on no
/// input row outside of that window.
fn trace(
    node: &LogicalPlan,
    column: usize,
    ascending: bool,
    path: &mut Vec<usize>,
    out: &mut Vec<Series>,
) -> Option<()> {
    let (child, input, column) = match node {
        LogicalPlan::TableScan(scan) => {
            out.push(Series::new(scan, column, path)?);
            return Some(());
        }
        LogicalPlan::Union(u) => {
            for (i, input) in u.inputs.iter().enumerate() {
                path.push(i);
                trace(input, column, ascending, path, out)?;
                path.pop();
            }
            return Some(());
        }
        LogicalPlan::Projection(p) => {
            let mut e = p.expr.get(column)?;
            while let Expr::Alias(a) = e {
                e = &a.expr
            }
            let Expr::Column(c) = e else { return None };
            (0, &p.input, p.input.schema().index_of_column(c).ok()?)
        }
        LogicalPlan::SubqueryAlias(a) => (0, &a.input, column),
        LogicalPlan::Filter(f) => (0, &f.input, column),
        LogicalPlan::Distinct(Distinct::All(input)) => (0, input, column),
        // Groups by time are complete within a window. DISTINCT is planned as
        // a group too. Grouping sets are a single expression, never a column.
        LogicalPlan::Aggregate(a) => {
            let Expr::Column(c) = a.group_expr.get(column)? else {
                return None;
            };
            if a.group_expr
                .iter()
                .any(|e| matches!(e, Expr::GroupingSet(_)))
            {
                return None;
            }
            (0, &a.input, a.input.schema().index_of_column(c).ok()?)
        }
        // The optimizer copies the limit below a join that keeps every row.
        LogicalPlan::Sort(s) => {
            let first = s.expr.first()?;
            let Expr::Column(c) = &first.expr else {
                return None;
            };
            if first.asc != ascending || s.input.schema().index_of_column(c).ok()? != column {
                return None;
            }
            (0, &s.input, column)
        }
        LogicalPlan::Join(j) => {
            use JoinType as J;
            let left = j.left.schema().fields().len();
            match j.join_type {
                J::Inner | J::Left if column < left => (0, &j.left, column),
                J::Inner | J::Right if column >= left => (1, &j.right, column - left),
                J::LeftSemi | J::LeftAnti => (0, &j.left, column),
                J::RightSemi | J::RightAnti => (1, &j.right, column),
                _ => return None,
            }
        }
        _ => return None,
    };
    path.push(child);
    trace(input, column, ascending, path, out)?;
    path.pop();
    Some(())
}

/// Add the bound directly above the scans at these paths.
fn narrow(
    plan: LogicalPlan,
    scans: &[(&[usize], &Column)],
    bound: i64,
    ascending: bool,
) -> DfResult<LogicalPlan> {
    if let [(path, time)] = scans
        && path.is_empty()
    {
        let time = Expr::Column((*time).clone());
        let at = lit(ScalarValue::TimestampNanosecond(
            Some(bound),
            Some("UTC".into()),
        ));
        let test = if ascending {
            time.lt_eq(at)
        } else {
            time.gt_eq(at)
        };
        return Where::try_new(test, Arc::new(plan)).map(LogicalPlan::Filter);
    }
    let mut child = 0;
    plan.map_children(|input| {
        let below = scans
            .iter()
            .filter(|(path, _)| path.first() == Some(&child))
            .map(|(path, time)| (&path[1..], *time))
            .collect::<Vec<_>>();
        child += 1;
        if below.is_empty() {
            return Ok(Transformed::no(input));
        }
        narrow(input, &below, bound, ascending).map(Transformed::yes)
    })
    .map(|t| t.data)
}
