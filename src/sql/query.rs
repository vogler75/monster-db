use super::{
    json, params,
    provider::Source,
    syntax::{self, Sql},
};
use crate::{
    columnar,
    engine::Database,
    error::{Error, Result},
    influx::{names::Stored, shared},
    value::{Field, Kind, Output, Value},
};
use datafusion::{
    catalog::{TableProvider, view::ViewTable},
    common::{DataFusionError, TableReference},
    execution::{context::SQLOptions, runtime_env::RuntimeEnvBuilder},
    logical_expr::{Expr, LogicalPlan},
    prelude::{SessionConfig, SessionContext},
    sql::parser::Statement as DFStatement,
};
use futures::TryStreamExt;
use sqlparser::ast::{SelectItem, SetExpr, Statement};
use std::sync::Arc;

pub const MAX_RESULT_BYTES: usize = 32 << 20;
pub fn df_error(e: DataFusionError) -> Error {
    let msg = e.to_string();
    let code = if msg.contains("No field") || msg.contains("column") && msg.contains("not found") {
        "42703"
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
    if let Some(a) = crate::archive::mounted(db) {
        ctx.register_table(
            TableReference::bare(a.catalog.schema.name.clone()),
            a.clone(),
        )
        .map_err(df_error)?;
    }
    Ok(ctx)
}

/// Plan the text of a stored Influx query against one read view.
async fn stored_plan(db: &Database, sql: &str) -> Result<(LogicalPlan, Statement)> {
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
    let mut statement = original.clone();
    let ctx = context(db)?;
    let rules = json::Rewriter::run(&mut statement)?;
    json::register(&ctx, &rules);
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
    Ok((plan, original))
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
    let (plan, statement) = stored_plan(db, sql).await?;
    let columns = shared::roles(output_columns(&plan))?;
    let mut relations = std::collections::BTreeSet::new();
    let _ = sqlparser::ast::visit_relations(&statement, |name| {
        if let Ok(name) = syntax::name(name)
            && (db.tables.contains_key(&name)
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
    use datafusion::logical_expr::{LogicalPlanBuilder, cast};
    let (plan, _) = stored_plan(db, &q.sql).await?;
    shared::check(q, output_columns(&plan))?;
    let columns = plan
        .schema()
        .iter()
        .zip(&q.columns)
        .map(|((table, f), c)| {
            let x = Expr::Column(datafusion::common::Column::new(table.cloned(), f.name()));
            let kind = c.kind.arrow();
            // Keep plain columns, so that filters still reach the storage.
            let x = if *f.data_type() == kind {
                x
            } else {
                cast(x, kind)
            };
            x.alias(&c.name)
        })
        .collect::<Vec<_>>();
    let plan = LogicalPlanBuilder::from(plan)
        .project(columns)
        .and_then(LogicalPlanBuilder::build)
        .map_err(df_error)?;
    Ok(Arc::new(ViewTable::new(plan, None)))
}

pub async fn read(
    db: &Database,
    sql: &Sql,
    params: &[(Kind, Value)],
    limit: usize,
    describe: bool,
) -> Result<Output> {
    read_as(db, sql, params, limit, describe, "monsterdb").await
}

pub async fn read_as(
    db: &Database,
    sql: &Sql,
    params: &[(Kind, Value)],
    limit: usize,
    describe: bool,
    user: &str,
) -> Result<Output> {
    if !sql.read_only() {
        return Err(Error::new("25006", "expected a read-only query"));
    }
    let mut statement = sql.statement().unwrap().clone();
    params::bind(&mut statement, params)?;
    execute_as(db, statement, limit, describe, user).await
}

pub async fn execute(
    db: &Database,
    statement: Statement,
    limit: usize,
    describe: bool,
) -> Result<Output> {
    execute_as(db, statement, limit, describe, "monsterdb").await
}

async fn execute_as(
    db: &Database,
    mut statement: Statement,
    limit: usize,
    describe: bool,
    user: &str,
) -> Result<Output> {
    let mut hints = vec![];
    if let Statement::Query(q) = &statement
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
    let ctx = context(db)?;
    let labels = super::catalog::register(&ctx, db, user, &mut statement)?;
    let rules = json::Rewriter::run(&mut statement)?;
    json::register(&ctx, &rules);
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
    let fields = plan
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let physical = Kind::from_field(f);
            let kind = hints
                .get(i)
                .copied()
                .flatten()
                // Prefer the source field resolved by the planner. A name
                // alone is ambiguous when joining JSON and JSONB columns.
                .filter(|k| !physical.document() && k.document() && k.arrow() == physical.arrow())
                .unwrap_or(physical);
            Field {
                name: labels.get(f.name()).unwrap_or(f.name()).to_owned(),
                kind,
                nullable: f.is_nullable(),
            }
        })
        .collect::<Vec<_>>();
    if describe {
        return Ok(Output::select(fields, vec![]));
    }
    let kinds = fields.iter().map(|f| f.kind).collect::<Vec<_>>();
    Source::plan_time_limit(&plan);
    Source::plan_distinct(&plan);
    let df = ctx.execute_logical_plan(plan).await.map_err(df_error)?;
    let mut stream = df
        .limit(0, Some(limit.saturating_add(1)))
        .map_err(df_error)?
        .execute_stream()
        .await
        .map_err(df_error)?;
    let mut rows = vec![];
    let mut bytes = 0;
    while let Some(batch) = stream.try_next().await.map_err(df_error)? {
        let chunk = columnar::rows(&batch, &kinds)?;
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
    use crate::{engine::State, ingest};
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
                    && !display.contains("SnapshotRows")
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
}
