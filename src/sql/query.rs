use super::{
    json,
    newest::Newest,
    params,
    provider::Source,
    syntax::{self, Sql},
    text, time, types,
};
use crate::{
    columnar,
    engine::Database,
    error::{Error, Result},
    influx::{names::Stored, shared},
    query_log::Viewer,
    schema::Column,
    value::{Field, Kind, Output, Value},
};
use datafusion::{
    catalog::{TableProvider, view::ViewTable},
    common::{
        DataFusionError, TableReference,
        tree_node::{Transformed, TreeNode},
    },
    execution::{SendableRecordBatchStream, context::SQLOptions, runtime_env::RuntimeEnvBuilder},
    logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, logical_plan::Analyze},
    prelude::{SessionConfig, SessionContext},
    sql::parser::Statement as DFStatement,
};
use futures::TryStreamExt;
use sqlparser::ast::{self, SelectItem, SetExpr, Statement};
use std::sync::Arc;

pub const MAX_RESULT_BYTES: usize = 32 << 20;
pub fn df_error(e: DataFusionError) -> Error {
    // Preserve the SQLSTATE from a table provider even through plan context.
    if let DataFusionError::External(source) = e.find_root()
        && let Some(err) = source.downcast_ref::<Error>()
    {
        return err.clone();
    }
    let msg = e.to_string();
    let code = if msg.contains("No field") || msg.contains("column") && msg.contains("not found") {
        "42703"
    } else if msg.contains("would be ambiguous") || msg.contains("unique expression names") {
        "42701"
    } else if msg.contains("table") && msg.contains("not found") {
        "42P01"
    } else if msg.contains("cast") || msg.contains("Cast") || msg.contains("JSON") {
        "22P02"
    } else if msg.contains("memory") {
        "53200"
    } else {
        "42000"
    };
    Error::new(code, msg)
}
/// Plan a complete, time-ordered copy of a range for a file. The sort spills to
/// `scratch`, so the size of the range does not bound its memory use.
pub(crate) async fn time_range(
    source: Arc<dyn datafusion::catalog::TableProvider>,
    time: &str,
    then: &[&str],
    (from, to): (i64, i64),
    scratch: &std::path::Path,
) -> Result<datafusion::execution::SendableRecordBatchStream> {
    use datafusion::{
        common::{Column, ScalarValue},
        logical_expr::{Expr, lit},
    };
    let rt = RuntimeEnvBuilder::new()
        .with_memory_limit(256 << 20, 0.9)
        .with_temp_file_path(scratch)
        .build_arc()
        .map_err(df_error)?;
    let ctx =
        SessionContext::new_with_config_rt(SessionConfig::new().with_target_partitions(1), rt);
    // Names are exact catalog identifiers, so never parse or fold them.
    let col = |name: &str| Expr::Column(Column::from_name(name));
    let at = |t| {
        lit(ScalarValue::TimestampNanosecond(
            Some(t),
            Some("UTC".into()),
        ))
    };
    let order = std::iter::once(time)
        .chain(then.iter().copied().filter(|&c| c != time))
        .map(|c| col(c).sort(true, false))
        .collect::<Vec<_>>();
    ctx.read_table(source)
        .and_then(|d| d.filter(col(time).gt_eq(at(from)).and(col(time).lt(at(to)))))
        .and_then(|d| d.sort(order))
        .map_err(df_error)?
        .execute_stream()
        .await
        .map_err(df_error)
}
pub(crate) fn empty_context() -> Result<SessionContext> {
    let conf = SessionConfig::new()
        .with_information_schema(false)
        .with_default_catalog_and_schema("monsterdb", "public")
        .with_target_partitions(2);
    let rt = RuntimeEnvBuilder::new()
        .with_memory_limit(256 << 20, 0.9)
        .build_arc()
        .map_err(df_error)?;
    let ctx = SessionContext::new_with_config_rt(conf, rt);
    // Keep the SQL surface local even when a new DataFusion version adds table functions.
    for name in ctx.state().table_functions().keys() {
        if !matches!(name.as_str(), "range" | "generate_series") {
            ctx.deregister_udtf(name)
        }
    }
    Ok(ctx)
}
fn context(db: &Database) -> Result<SessionContext> {
    let ctx = empty_context()?;
    for (name, t) in &db.tables {
        if name == crate::graph::REGISTRY {
            continue;
        }
        ctx.register_table(TableReference::bare(name.clone()), Arc::new(Source::new(t)))
            .map_err(df_error)?;
    }
    for v in db.joined() {
        ctx.register_table(
            TableReference::bare(v.name.clone()),
            db.measurement(v)?.provider(),
        )
        .map_err(df_error)?;
    }
    for (name, definition) in &db.external {
        ctx.register_table(
            TableReference::bare(name.clone()),
            definition.source(&db.files),
        )
        .map_err(df_error)?;
    }
    if let Some(a) = crate::archive::mounted(db) {
        ctx.register_table(
            TableReference::bare(a.catalog.schema.name.clone()),
            a.clone(),
        )
        .map_err(df_error)?;
    }
    Ok(ctx)
}

/// Plan a statement that may only read.
/// Whether a query asks for row locks.
pub(super) fn locks(sql: &Sql) -> bool {
    use sqlparser::ast::{Query, Visit, Visitor};
    struct Find;
    impl Visitor for Find {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> std::ops::ControlFlow<()> {
            if q.locks.is_empty() {
                std::ops::ControlFlow::Continue(())
            } else {
                std::ops::ControlFlow::Break(())
            }
        }
    }
    sql.statement()
        .is_some_and(|s| s.visit(&mut Find).is_break())
}
pub(super) async fn plan(ctx: &SessionContext, mut statement: Statement) -> Result<LogicalPlan> {
    let rules = json::Rewriter::run(&mut statement)?;
    json::register(ctx, &rules);
    text::register(ctx);
    time::register(ctx);
    types::register(ctx);
    let plan = ctx
        .state()
        .statement_to_plan(DFStatement::Statement(Box::new(statement)))
        .await
        .map_err(df_error)?;
    SQLOptions::new()
        .with_allow_copy(false)
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(&plan)
        .map_err(|_| Error::new("25006", "only read-only query plans are permitted"))?;
    byte_literals(plan).map_err(df_error)
}
/// Text compared with a `BYTEA` value has the form `'\x01ff'`. The planner
/// would compare its characters instead.
fn byte_literals(plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    use datafusion::{
        arrow::datatypes::DataType,
        common::{DFSchema, ScalarValue},
        logical_expr::{ExprSchemable, expr_rewriter::NamePreserver, utils::merge_schema},
    };
    let parse = |e: &mut Expr| -> datafusion::error::Result<bool> {
        let Expr::Literal(ScalarValue::Utf8(Some(text)), meta) = &*e else {
            return Ok(false);
        };
        let value = Kind::Bytes
            .parse(text)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let value = match value {
            Value::Bytes(v) => ScalarValue::Binary(Some(v)),
            _ => ScalarValue::Binary(None),
        };
        *e = Expr::Literal(value, meta.clone());
        Ok(true)
    };
    let convert = |mut e: Expr, schema: &DFSchema| {
        let binary = |e: &Expr| matches!(e.get_type(schema), Ok(DataType::Binary));
        let mut changed = false;
        match &mut e {
            Expr::BinaryExpr(b) => {
                if binary(&b.left) {
                    changed = parse(&mut b.right)?;
                } else if binary(&b.right) {
                    changed = parse(&mut b.left)?;
                }
            }
            Expr::InList(l) if binary(&l.expr) => {
                for e in &mut l.list {
                    changed |= parse(e)?;
                }
            }
            Expr::Between(b) if binary(&b.expr) => {
                changed = parse(&mut b.low)?;
                changed |= parse(&mut b.high)?;
            }
            _ => (),
        }
        Ok(if changed {
            Transformed::yes(e)
        } else {
            Transformed::no(e)
        })
    };
    let node = |plan: LogicalPlan| {
        let schema = merge_schema(&plan.inputs());
        // Other nodes refer to a result by the text of its expression.
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|e| {
            let name = names.save(&e);
            let e = e.transform_up(|e| convert(e, &schema))?;
            Ok(e.update_data(|e| name.restore(e)))
        })
    };
    Ok(plan.transform_up_with_subqueries(node)?.data)
}
/// Plan the stored text of a view with the relations of its session.
pub(crate) async fn plan_text(ctx: &SessionContext, sql: &str) -> Result<(LogicalPlan, Statement)> {
    let parsed = syntax::one(sql)?;
    let Some(statement @ Statement::Query(_)) = parsed.statement() else {
        return Err(Error::syntax("expected a SELECT statement"));
    };
    Ok((plan(ctx, statement.clone()).await?, statement.clone()))
}
/// Types that the text of a query suggests for its result columns.
pub(super) fn hints(statement: &Statement, db: &Database) -> Vec<Option<Kind>> {
    let mut hints = vec![];
    if let Statement::Query(q) = statement
        && let SetExpr::Select(select) = q.body.as_ref()
    {
        for item in &select.projection {
            let expr = match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => {
                    hints.clear();
                    break;
                }
            };
            hints.push(params::hint(expr, db));
        }
    }
    hints
}
/// The SQL types of the result columns.
pub(super) fn kinds(plan: &LogicalPlan, hints: &[Option<Kind>]) -> Vec<Kind> {
    plan.schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let physical = Kind::from_field(f);
            hints
                .get(i)
                .copied()
                .flatten()
                // Prefer the source field resolved by the planner. A name
                // alone is ambiguous when joining JSON and JSONB columns.
                .filter(|k| !physical.document() && k.document() && k.arrow() == physical.arrow())
                .unwrap_or(physical)
        })
        .collect()
}
/// Give the result of a plan exactly these column names and types.
pub(crate) fn typed(plan: LogicalPlan, columns: &[Column]) -> Result<LogicalPlan> {
    use datafusion::{
        arrow::compute::can_cast_types,
        common::metadata::FieldMetadata,
        logical_expr::{LogicalPlanBuilder, cast},
    };
    if plan.schema().fields().len() != columns.len() {
        return Err(Error::internal("result columns of a view changed"));
    }
    let columns = plan
        .schema()
        .iter()
        .zip(columns)
        .map(|((table, f), c)| {
            let x = Expr::Column(datafusion::common::Column::new(table.cloned(), f.name()));
            let kind = c.kind.arrow();
            // Keep plain columns, so that filters still reach the storage.
            let x = if *f.data_type() == kind {
                x
            } else if can_cast_types(f.data_type(), &kind) {
                cast(x, kind)
            } else {
                return Err(Error::unsupported(format!(
                    "column {} has the unsupported type {}, add a CAST",
                    c.name,
                    f.data_type()
                )));
            };
            Ok(if c.kind.document() {
                let field = columnar::arrow_field(c, false);
                x.alias_with_metadata(&c.name, Some(FieldMetadata::from(&field)))
            } else {
                x.alias(&c.name)
            })
        })
        .collect::<Result<Vec<_>>>()?;
    LogicalPlanBuilder::from(plan)
        .project(columns)
        .and_then(LogicalPlanBuilder::build)
        .map_err(df_error)
}

/// Plan the text of a stored Influx query against one read view.
async fn stored_plan(db: &Database, sql: &str, describe: bool) -> Result<(LogicalPlan, Statement)> {
    let parsed = syntax::one(sql)?;
    let Some(statement @ Statement::Query(q)) = parsed.statement() else {
        return Err(Error::syntax("expected a SELECT statement"));
    };
    fn wildcard(body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(s) => s.projection.iter().any(|i| {
                matches!(
                    i,
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
                )
            }),
            SetExpr::Query(q) => wildcard(&q.body),
            SetExpr::SetOperation { left, right, .. } => wildcard(left) || wildcard(right),
            _ => false,
        }
    }
    if wildcard(&q.body) {
        return Err(Error::invalid("list the columns instead of SELECT *"));
    }
    if !params::infer(&parsed, db, &[])?.is_empty() {
        return Err(Error::invalid("a stored query cannot have parameters"));
    }
    let original = statement.clone();
    let statement = original.clone();
    let ctx = context(db)?;
    super::views::register(&ctx, db, &statement, describe).await?;
    Ok((plan(&ctx, statement).await?, original))
}
fn output_columns(plan: &LogicalPlan) -> Vec<(String, Option<Kind>)> {
    use datafusion::arrow::datatypes::DataType as D;
    plan.schema()
        .fields()
        .iter()
        .map(|f| {
            let kind = match f.data_type() {
                D::Utf8 | D::LargeUtf8 | D::Utf8View => {
                    Some(Kind::from_field(f)).filter(|k| !k.document())
                }
                D::Timestamp(..) => Some(Kind::Time),
                D::Date32 | D::Date64 => None,
                t => Some(Kind::from_arrow(t)).filter(|k| *k != Kind::Text),
            };
            (f.name().clone(), kind)
        })
        .collect()
}
/// Check a query for an Influx database and describe its result.
pub async fn inspect(db: &Database, sql: &str) -> Result<Stored> {
    let (plan, statement) = stored_plan(db, sql, true).await?;
    let columns = shared::roles(output_columns(&plan))?;
    let mut relations = std::collections::BTreeSet::new();
    let _ = sqlparser::ast::visit_relations(&statement, |name| {
        if let Ok(name) = syntax::name(name)
            && (db.tables.contains_key(&name)
                || db.external.contains_key(&name)
                || db.sql_views.contains_key(&name)
                || db.views.get(&name).is_some_and(|v| v.join.is_some()))
        {
            relations.insert(name);
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    Ok(Stored {
        sql: sql.to_owned(),
        columns,
        relations: relations.into_iter().collect(),
    })
}
/// The rows of a stored query with exactly the column types of its description.
pub async fn stored(db: &Database, q: &Stored) -> Result<Arc<dyn TableProvider>> {
    let (plan, _) = stored_plan(db, &q.sql, false).await?;
    shared::check(q, output_columns(&plan))?;
    let plan = typed(plan, &q.columns)?;
    Ok(Arc::new(ViewTable::new(plan, None)))
}

pub async fn read(
    db: &Database,
    sql: &Sql,
    params: &[(Kind, Value)],
    limit: usize,
    describe: bool,
) -> Result<Output> {
    read_as(db, sql, params, limit, describe, "monsterdb", None).await
}

pub async fn read_as(
    db: &Database,
    sql: &Sql,
    params: &[(Kind, Value)],
    limit: usize,
    describe: bool,
    user: &str,
    log: Option<&Viewer<'_>>,
) -> Result<Output> {
    if !sql.read_only() {
        return Err(Error::new("25006", "expected a read-only query"));
    }
    let mut statement = sql.statement().unwrap().clone();
    let selection = if describe || db.graphs.is_empty() {
        None
    } else {
        crate::graph::optimize::detect(db, &statement, params)
    };
    params::bind(&mut statement, params)?;
    execute_as(db, statement, limit, describe, user, log, selection).await
}

pub async fn execute(
    db: &Database,
    statement: Statement,
    limit: usize,
    describe: bool,
) -> Result<Output> {
    execute_as(db, statement, limit, describe, "monsterdb", None, None).await
}

/// The planner rejects a result with two equal expressions. PostgreSQL allows it,
/// and a description has them where only the parameters differ. Give the later
/// ones a name of their own, and return what the client sees instead.
fn name_repeated(statement: &mut Statement) -> Vec<(String, String)> {
    let Statement::Query(q) = statement else {
        return vec![];
    };
    let SetExpr::Select(select) = q.body.as_mut() else {
        return vec![];
    };
    let mut seen = std::collections::HashSet::new();
    let mut labels = vec![];
    for (i, item) in select.projection.iter_mut().enumerate() {
        let SelectItem::UnnamedExpr(expr) = item else {
            continue;
        };
        if seen.insert(expr.to_string()) {
            continue;
        }
        let label = match &*expr {
            ast::Expr::Identifier(name) => syntax::ident(name),
            ast::Expr::CompoundIdentifier(path) => {
                path.last().map(syntax::ident).unwrap_or_default()
            }
            ast::Expr::Function(f) => f.name.to_string().to_lowercase(),
            _ => "?column?".into(),
        };
        let alias = format!("__mdb_column_{i}");
        *item = SelectItem::ExprWithAlias {
            expr: expr.clone(),
            alias: ast::Ident::new(alias.clone()),
        };
        labels.push((alias, label));
    }
    labels
}

struct PlannedRead {
    ctx: SessionContext,
    plan: LogicalPlan,
    fields: Vec<Field>,
    graph: Vec<String>,
}

async fn prepare_read(
    db: &Database,
    mut statement: Statement,
    describe: bool,
    user: &str,
    log: Option<&Viewer<'_>>,
    selection: Option<crate::graph::optimize::Selection>,
) -> Result<PlannedRead> {
    let hints = hints(&statement, db);
    let ctx = context(db)?;
    super::views::register(&ctx, db, &statement, describe).await?;
    let mut labels = super::catalog::register(&ctx, db, user, log, &mut statement)?;
    labels.extend(name_repeated(&mut statement));
    let graph = crate::graph::sql::register(&ctx, db, &mut statement, describe, selection).await?;
    let plan = plan(&ctx, statement).await?;
    let fields = plan
        .schema()
        .fields()
        .iter()
        .zip(kinds(&plan, &hints))
        .map(|(f, kind)| Field {
            name: labels.get(f.name()).unwrap_or(f.name()).to_owned(),
            kind,
            nullable: f.is_nullable(),
        })
        .collect::<Vec<_>>();
    Ok(PlannedRead {
        ctx,
        plan,
        fields,
        graph,
    })
}

/// COPY consumes batches under backpressure instead of collecting a bounded
/// interactive result. Use the same providers, rewrites and read-only checks.
pub(crate) async fn copy_stream(
    db: &Database,
    statement: Statement,
    user: &str,
    log: Option<&Viewer<'_>>,
) -> Result<(Vec<Field>, SendableRecordBatchStream)> {
    row_stream(db, statement, &[], user, log).await
}
pub(crate) async fn row_stream(
    db: &Database,
    mut statement: Statement,
    bindings: &[(Kind, Value)],
    user: &str,
    log: Option<&Viewer<'_>>,
) -> Result<(Vec<Field>, SendableRecordBatchStream)> {
    params::bind(&mut statement, bindings)?;
    let PlannedRead {
        ctx, plan, fields, ..
    } = prepare_read(db, statement, false, user, log, None).await?;
    Source::plan_time_limit(&plan);
    Source::plan_distinct(&plan);
    let frame = ctx.execute_logical_plan(plan).await.map_err(df_error)?;
    Ok((fields, frame.execute_stream().await.map_err(df_error)?))
}

async fn execute_as(
    db: &Database,
    statement: Statement,
    limit: usize,
    describe: bool,
    user: &str,
    log: Option<&Viewer<'_>>,
    selection: Option<crate::graph::optimize::Selection>,
) -> Result<Output> {
    if !describe && let Some(out) = super::direct::select(db, &statement, limit)? {
        return Ok(out);
    }
    let PlannedRead {
        ctx,
        plan,
        fields,
        graph,
    } = prepare_read(db, statement, describe, user, log, selection).await?;
    if describe {
        return Ok(Output::select(fields, vec![]));
    }
    let kinds = fields.iter().map(|f| f.kind).collect::<Vec<_>>();
    let explain = matches!(plan, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_));
    let annotate = |mut out: Output| {
        if explain && !graph.is_empty() && out.fields.len() == 2 {
            out.rows.insert(
                0,
                vec![Value::Text("graph".into()), Value::Text(graph.join("\n"))],
            );
        }
        out
    };
    // EXPLAIN shows how the query itself runs, with the same shortcuts.
    let query = match &plan {
        LogicalPlan::Explain(e) => &*e.plan,
        LogicalPlan::Analyze(a) => &*a.input,
        _ => &plan,
    };
    let limited = Source::plan_time_limit(query).is_some();
    Source::plan_distinct(query);
    if let LogicalPlan::Analyze(a) = &plan {
        let analyze = |input| {
            LogicalPlan::Analyze(Analyze {
                input: Arc::new(input),
                ..a.clone()
            })
        };
        if !limited && let Some(mut newest) = Newest::find(&ctx, query) {
            while let Some(window) = newest.window().await? {
                if count(&ctx, window.clone(), newest.rows).await? >= newest.rows {
                    return run(&ctx, analyze(window), fields, &kinds, limit, true)
                        .await
                        .map(annotate);
                }
            }
        }
        let input = LogicalPlanBuilder::from(query.clone())
            .limit(0, Some(limit.saturating_add(1)))
            .and_then(|b| b.build())
            .map_err(df_error)?;
        return run(&ctx, analyze(input), fields, &kinds, limit, true)
            .await
            .map(annotate);
    }
    if !limited
        && !explain
        && let Some(mut newest) = Newest::find(&ctx, &plan)
    {
        while let Some(window) = newest.window().await? {
            let out = run(&ctx, window, fields.clone(), &kinds, limit, false).await?;
            if out.truncated || out.rows.len() >= newest.rows {
                return Ok(out);
            }
        }
    }
    run(&ctx, plan, fields, &kinds, limit, explain)
        .await
        .map(annotate)
}
/// Rows of a plan, or at least `enough` of them.
async fn count(ctx: &SessionContext, plan: LogicalPlan, enough: usize) -> Result<usize> {
    let df = ctx.execute_logical_plan(plan).await.map_err(df_error)?;
    let mut stream = df.execute_stream().await.map_err(df_error)?;
    let mut rows = 0;
    while rows < enough
        && let Some(batch) = stream.try_next().await.map_err(df_error)?
    {
        rows += batch.num_rows();
    }
    Ok(rows)
}
async fn run(
    ctx: &SessionContext,
    plan: LogicalPlan,
    fields: Vec<Field>,
    kinds: &[Kind],
    limit: usize,
    explain: bool,
) -> Result<Output> {
    let df = ctx.execute_logical_plan(plan).await.map_err(df_error)?;
    // EXPLAIN must stay the root of its plan. Its result is short.
    let df = if explain {
        df
    } else {
        df.limit(0, Some(limit.saturating_add(1)))
            .map_err(df_error)?
    };
    let mut stream = df.execute_stream().await.map_err(df_error)?;
    let mut rows = vec![];
    let mut bytes = 0;
    while let Some(batch) = stream.try_next().await.map_err(df_error)? {
        let chunk = columnar::rows(&batch, kinds)?;
        bytes += chunk.iter().flatten().map(Value::bytes).sum::<usize>();
        if bytes > MAX_RESULT_BYTES {
            return Err(Error::limit(
                "result exceeds 32 MiB, use LIMIT or narrower columns",
            ));
        }
        rows.extend(chunk);
        if rows.len() > limit {
            break;
        }
    }
    let truncated = rows.len() > limit;
    rows.truncate(limit);
    let mut out = Output::select(fields, rows);
    out.truncated = truncated;
    Ok(out)
}

pub async fn select(db: &Database, sql: &str, limit: usize) -> Result<Output> {
    read(db, &syntax::one(sql)?, &[], limit, false).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{engine::State, ingest, table::Filter};
    #[tokio::test]
    async fn select_documents() {
        let state = State::initial("lab");
        let d = state.database("lab").unwrap();
        let out = select(
            d,
            r#"SELECT '{"v":null}'::jsonb ? 'v' AS has_v,
        jsonb_typeof('{"v":null}'::jsonb->'v') AS typ,
        '{"v":null}'::jsonb->>'v' AS txt,
        '{"v":null}'::jsonb->'v' AS doc,
        '{"x":[1,2]}'::jsonb#>>'{x,-1}' AS num,
        JSON_VALUE('{"x":"12.25"}'::jsonb,'$.x' RETURNING DOUBLE PRECISION) AS n,
        JSON_EXISTS('{"v":null}'::jsonb,'$.v') AS present,
        JSON_QUERY('{"v":[4]}'::jsonb,'$.v') AS arr"#,
            100,
        )
        .await
        .unwrap();
        assert_eq!(
            out.rows[0],
            [
                Value::Bool(true),
                Value::Text("null".into()),
                Value::Null,
                Value::Jsonb("null".into()),
                Value::Text("2".into()),
                Value::Float(12.25),
                Value::Bool(true),
                Value::Json("[4]".into())
            ]
        );
        assert!(
            select(d, "SELECT * FROM read_parquet('foo')", 10)
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn scalar_jsonb_subscripts() {
        let state = State::initial("lab");
        let result = select(
            state.database("lab").unwrap(),
            r#"SELECT
            '77'::jsonb -> 0 AS positive_index,
            'false'::jsonb ->> -1 AS negative_index,
            'null'::jsonb -> 0 AS null_document,
            'null'::jsonb ->> 0 AS null_text,
            '77'::json -> 0 AS plain_json,
            '77'::jsonb #> '{0}' AS path,
            '77'::jsonb -> '0' AS object_key,
            '77'::jsonb -> 1 AS out_of_range,
            '{"x":25}'::jsonb -> 'x' ->> -1 AS nested,
            '{"0":33}'::jsonb -> 0 AS numeric_object
        "#,
            1,
        )
        .await
        .unwrap();
        assert_eq!(
            result.rows[0],
            [
                Value::Jsonb("77".into()),
                Value::Text("false".into()),
                Value::Jsonb("null".into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Text("25".into()),
                Value::Null
            ]
        );
    }

    #[tokio::test]
    async fn scan_arrow_and_disk() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let cmd = ingest::prepare(
            &state,
            "lab",
            include_str!("../../tests/cluster/fixtures/readings.lp"),
            "s",
            0,
        )
        .unwrap();
        state.apply(&cmd, 1).unwrap();
        let (snapshot, _) = state.checkpoint(dir.path(), true).unwrap();
        for s in [&state, &snapshot] {
            let db = s.database("lab").unwrap();
            let plan = context(db)
                .unwrap()
                .sql("SELECT count(*) AS n FROM readings r")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let display = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            assert!(
                display.contains("PlaceholderRowExec")
                    && !display.contains("CountedScan")
                    && !display.contains("StreamingTableExec"),
                "{display}"
            );
            // Five input lines merge into four points.
            assert_eq!(
                select(db, "select count(*) from readings", 1)
                    .await
                    .unwrap()
                    .rows[0],
                [Value::Int(4)]
            );
            let out = select(
                s.database("lab").unwrap(),
                "SELECT count(*) AS n, avg(temperature) AS t FROM readings WHERE machine = 'M7'",
                10,
            )
            .await
            .unwrap();
            assert_eq!(out.rows[0], [Value::Int(3), Value::Float(22.)]);
        }
    }

    /// The first input of a hash join is held in memory, so it must be the
    /// small table whatever the order in the query.
    #[tokio::test]
    async fn join_order_does_not_matter() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let mut points = String::new();
        for i in 0..2000 {
            points += &format!("events,measurement=t{} value={i} {i}\n", i % 4);
        }
        for i in 0..3 {
            points += &format!("tags,name=t{i} alias=\"a{i}\" 0\n");
        }
        let cmd = ingest::prepare(&state, "lab", &points, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let (snapshot, _) = state.checkpoint(dir.path(), true).unwrap();
        let on = "ON e.measurement = t.name";
        let cases = [
            (format!("events e JOIN tags t {on}"), "tags", 1500),
            (format!("tags t JOIN events e {on}"), "tags", 1500),
            (format!("events e LEFT JOIN tags t {on}"), "tags", 2000),
            (format!("tags t RIGHT JOIN events e {on}"), "tags", 2000),
            // Filters and subqueries keep the estimate.
            (
                format!("(SELECT * FROM events WHERE value >= 0) e JOIN tags t {on}"),
                "tags",
                1500,
            ),
            // One row by its full key is smaller than any table.
            (
                format!(
                    "tags t JOIN (SELECT * FROM events WHERE measurement = 't1' \
                     AND time = TIMESTAMP '1970-01-01T00:00:01Z') e {on}"
                ),
                "events",
                1,
            ),
        ];
        for s in [&state, &snapshot] {
            let db = s.database("lab").unwrap();
            for (from, loaded, rows) in &cases {
                let sql = format!("SELECT e.time, e.value, t.alias FROM {from}");
                let plan = context(db)
                    .unwrap()
                    .sql(&sql)
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                let display = datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(true)
                    .to_string();
                let first = display
                    .lines()
                    .find(|l| l.contains("StreamingTableExec"))
                    .unwrap();
                // Only the lookup table has the alias column.
                assert_eq!(
                    first.contains("alias"),
                    *loaded == "tags",
                    "{sql}\n{display}"
                );
                let out = select(db, &sql, 10_000).await.unwrap();
                assert_eq!(out.rows.len(), *rows, "{sql}");
            }
        }
    }

    /// EXPLAIN ANALYZE shows what a scan read. A few values of a tag, also
    /// below a view and a join, must not read the rows of all others.
    #[tokio::test]
    async fn explain_analyze_shows_what_a_scan_reads() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let mut points = String::new();
        for i in 0..4000 {
            points += &format!("events,measurement=t{} value={i} {i}\n", i % 8);
        }
        points += "tags,name=t1 alias=\"a\" 0\ntags,name=t2 alias=\"b\" 0\n";
        let cmd = ingest::prepare(&state, "lab", &points, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let (snapshot, _) = state.checkpoint(dir.path(), true).unwrap();
        let join = "SELECT count(*) FROM events e JOIN tags t ON e.measurement=t.name";
        let two = "measurement IN ('t1', 't2')";
        for s in [&state, &snapshot] {
            let db = s.database("lab").unwrap();
            for (sql, selected, read) in [
                (
                    format!("SELECT count(*) FROM events WHERE {two}"),
                    "measurement",
                    1000,
                ),
                (format!("{join} WHERE {two}"), "measurement", 1000),
                (
                    format!(
                        "SELECT count(*) FROM events WHERE {two} AND time < '1970-01-01T00:01:20Z'"
                    ),
                    "time, measurement",
                    20,
                ),
            ] {
                let out = select(db, &sql, 10).await.unwrap();
                assert_eq!(out.rows[0], [Value::Int(read)], "{sql}");
                let out = select(db, &format!("EXPLAIN ANALYZE {sql}"), 10)
                    .await
                    .unwrap();
                let Value::Text(plan) = &out.rows[0][1] else {
                    panic!("no plan");
                };
                let scan = plan.lines().find(|l| l.contains("table=events")).unwrap();
                assert!(
                    scan.contains(&format!("selected_by=[{selected}]")),
                    "{plan}"
                );
                let rows = if read == 1000 {
                    "output_rows=1.00 K".into()
                } else {
                    format!("output_rows={read}")
                };
                assert!(
                    scan.contains(&rows) && scan.contains("read_time="),
                    "{plan}"
                );
            }
            // The shortcut for the newest rows and the row limit apply, too.
            for (sql, limit) in [
                (
                    "SELECT e.time, t.alias FROM events e LEFT JOIN tags t ON e.measurement=t.name ORDER BY e.time DESC LIMIT 2",
                    10,
                ),
                ("SELECT * FROM events ORDER BY time DESC LIMIT 2", 10),
            ] {
                let out = select(db, &format!("EXPLAIN ANALYZE {sql}"), limit)
                    .await
                    .unwrap();
                let Value::Text(plan) = &out.rows[0][1] else {
                    panic!("no plan");
                };
                let scan = plan.lines().find(|l| l.contains("table=events")).unwrap();
                assert!(!scan.contains("output_rows=4.00 K"), "{plan}");
                assert!(!scan.contains("imported_files"), "{plan}");
            }
            // The tags are combined with OR only on the same column.
            let out = select(
                db,
                "SELECT count(*) FROM events WHERE measurement='t1' OR value=2",
                10,
            )
            .await
            .unwrap();
            assert_eq!(out.rows[0], [Value::Int(501)]);
        }
    }

    /// The newest and oldest rows come from a window at that end of the series.
    /// Every shape must return what the complete sort returns.
    #[tokio::test]
    async fn newest_rows_through_any_plan() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let mut points = String::new();
        for i in 0..40_000 {
            // Tag `rare` only exists near the oldest end, `none` has no lookup row.
            let tag = match i {
                100..105 => "rare",
                _ if i % 3 == 0 => "none",
                _ if i % 2 == 0 => "a",
                _ => "b",
            };
            // Four rows share each time.
            points += &format!("events,tag={tag},n=n{} value={i} {}\n", i % 4, i / 4 * 7);
        }
        for i in 0..50 {
            points += &format!("other,tag=a value={i} {}\n", 69_000 + i * 60);
        }
        // Only the oldest row of this tag has a value.
        for i in 0..5 {
            let field = if i == 0 { "value" } else { "extra" };
            points += &format!("events,tag=empty,n=n0 {field}=1 {}\n", 69_994 + i);
        }
        for t in ["a", "b", "rare"] {
            points += &format!("tags,name={t} alias=\"{t}{t}\" 0\n");
        }
        let cmd = ingest::prepare(&state, "lab", &points, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let (snapshot, _) = state.checkpoint(dir.path(), true).unwrap();
        // Text, and whether a window answers it without the whole series.
        let cases = [
            ("SELECT time AS t, value FROM events", "t", true),
            (
                "SELECT e.time AS t, e.value, g.alias FROM events e JOIN tags g ON e.tag = g.name",
                "t",
                true,
            ),
            (
                "SELECT e.time AS t, e.value, g.alias FROM tags g JOIN events e ON e.tag = g.name",
                "t",
                true,
            ),
            (
                "SELECT e.time AS t, e.value, g.alias FROM events e LEFT JOIN tags g ON e.tag = g.name",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE value % 5 = 1",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE time < TIMESTAMP '1970-01-01T10:00:00Z'",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE time > TIMESTAMP '1970-01-01T10:00:00Z' AND value % 2 = 0",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE tag IN (SELECT name FROM tags)",
                "t",
                true,
            ),
            (
                "SELECT DISTINCT time AS t, n AS value FROM events",
                "t",
                true,
            ),
            (
                "SELECT * FROM (SELECT time AS t, value FROM events UNION ALL SELECT time, value FROM other) u",
                "t",
                true,
            ),
            (
                "SELECT time AS t, sum(value) AS value FROM events GROUP BY time",
                "t",
                true,
            ),
            // Windows hold rows of the wanted tags only.
            (
                "SELECT time AS t, value FROM events WHERE tag = 'rare'",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE tag = 'rare' AND value IS NOT NULL",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE tag = 'empty' AND value IS NOT NULL",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE tag IN ('rare', 'b') AND value % 5 = 1",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE tag = 'a' AND time < TIMESTAMP '1970-01-01T10:00:00Z' AND value IS NOT NULL",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE tag = 'missing' AND value IS NOT NULL",
                "t",
                true,
            ),
            // Too few matches in every window.
            (
                "SELECT e.time AS t, e.value FROM events e JOIN tags g ON e.tag = g.name WHERE g.alias = 'rarerare'",
                "t",
                true,
            ),
            (
                "SELECT time AS t, value FROM events WHERE value < 0",
                "t",
                true,
            ),
            // The order or the rows depend on more than the window.
            (
                "SELECT time + INTERVAL '1 second' AS t, value FROM events",
                "t",
                false,
            ),
            (
                "SELECT e.time AS t, g.name AS value FROM tags g LEFT JOIN events e ON e.tag = g.name",
                "t",
                false,
            ),
            (
                "SELECT max(time) AS t, tag AS value FROM events GROUP BY tag",
                "t",
                false,
            ),
            (
                "SELECT time AS t, row_number() OVER (ORDER BY time, value) AS value FROM events",
                "t",
                false,
            ),
        ];
        for s in [&state, &snapshot] {
            let db = s.database("lab").unwrap();
            for (text, by, windowed) in cases {
                for (direction, page) in [
                    ("DESC", "LIMIT 7"),
                    ("ASC", "LIMIT 7"),
                    ("DESC", "LIMIT 5 OFFSET 9"),
                ] {
                    let sql = format!("{text} ORDER BY {by} {direction}, value {page}");
                    let ctx = context(db).unwrap();
                    let plan = plan(
                        &ctx,
                        syntax::one(&sql).unwrap().statement().unwrap().clone(),
                    )
                    .await
                    .unwrap();
                    assert_eq!(Newest::find(&ctx, &plan).is_some(), windowed, "{sql}");
                    let fields = (0..plan.schema().fields().len())
                        .map(|i| Field {
                            name: i.to_string(),
                            kind: Kind::from_field(plan.schema().field(i)),
                            nullable: true,
                        })
                        .collect::<Vec<_>>();
                    let kinds = fields.iter().map(|f| f.kind).collect::<Vec<_>>();
                    let all = run(&ctx, plan, fields, &kinds, 100, false).await.unwrap();
                    assert_eq!(select(db, &sql, 100).await.unwrap().rows, all.rows, "{sql}");
                }
            }
        }
        // The first window is a small part of the series.
        let db = state.database("lab").unwrap();
        let ctx = context(db).unwrap();
        let sql = "SELECT time AS t FROM events ORDER BY t DESC LIMIT 3";
        let plan = plan(&ctx, syntax::one(sql).unwrap().statement().unwrap().clone())
            .await
            .unwrap();
        let window = Newest::find(&ctx, &plan).unwrap().window().await.unwrap();
        let text = window.unwrap().display_indent().to_string();
        assert!(text.contains("Filter: events.time >= "), "{text}");
        let table = db.table("events").unwrap();
        let bound = table
            .regular_bound(i64::MIN, i64::MAX, 1024, false)
            .unwrap();
        // 40,000 rows end at 69,993 seconds, with 34 or 35 rows a minute.
        assert!(bound > 68_000 * 1_000_000_000, "{bound}");

        // For a tag the boundary is exact and ignores deleted rows.
        let mut table = table.clone();
        let tag = table.schema.idx("tag").unwrap();
        let time = table.schema.time().unwrap();
        let newest = table
            .scan(&Filter::default(), &table.columns())
            .unwrap()
            .into_iter()
            .filter(|r| r[tag].text() == Some("a"))
            .max_by_key(|r| match r[time] {
                Value::Time(t) => t,
                _ => unreachable!("time column"),
            })
            .unwrap();
        let key = table.schema.key(&newest).unwrap();
        table.put(&key, None, 2).unwrap();
        let times = |name: &str| {
            let mut times = table
                .scan(&Filter::default(), &[tag, time])
                .unwrap()
                .iter()
                .filter(|r| r[0].text() == Some(name))
                .map(|r| match r[1] {
                    Value::Time(t) => t,
                    _ => unreachable!("time column"),
                })
                .collect::<Vec<_>>();
            times.sort_unstable();
            times
        };
        for name in ["a", "rare", "missing"] {
            let f = Filter {
                tags: [(tag, name.to_owned())].into(),
                ..Filter::default()
            };
            let times = times(name);
            for need in [1, 3, 5, 6, 5000] {
                let oldest = times.get(need - 1).copied();
                let latest = times.len().checked_sub(need).map(|i| times[i]);
                let bound = |asc| table.tagged_bound(&f, need, asc, || false);
                assert_eq!(bound(true), oldest, "{name} {need}");
                assert_eq!(bound(false), latest, "{name} {need}");
            }
        }
    }
}
