//! Infer PostgreSQL parameter OIDs from columns and explicit casts. Substitute
//! typed AST literals for execution. A parameter can never introduce SQL tokens.
use super::{
    json::literal,
    syntax::{self, Sql},
    views::SqlView,
};
use crate::{
    engine::Database,
    error::{Error, Result},
    schema::Schema,
    value::{Kind, Value},
};
use sqlparser::{
    ast::{
        self, AssignmentTarget, Expr, SetExpr, Statement, TableFactor, TableObject, Visit, VisitMut,
    },
    dialect::PostgreSqlDialect,
    parser::Parser,
};
use std::ops::ControlFlow;

pub fn table(factor: &TableFactor) -> Result<String> {
    if let TableFactor::Table {
        name, args: None, ..
    } = factor
    {
        syntax::name(name)
    } else {
        Err(Error::unsupported("expected a base table"))
    }
}
pub fn target(t: &TableObject) -> Result<String> {
    if let TableObject::TableName(n) = t {
        syntax::name(n)
    } else {
        Err(Error::unsupported("expected a target table"))
    }
}
pub fn insert_columns(s: &Schema, names: &[ast::ObjectName]) -> Result<Vec<usize>> {
    if names.is_empty() {
        return Ok(s
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.generated.is_none())
            .map(|(i, _)| i)
            .collect());
    }
    let mut cols = vec![];
    for n in names {
        let i = s.idx(&syntax::name(n)?)?;
        if s.columns[i].generated.is_some() {
            return Err(Error::new("428C9", "cannot supply a generated column"));
        }
        if cols.contains(&i) {
            return Err(Error::new("42701", "duplicate insert column"));
        }
        cols.push(i)
    }
    Ok(cols)
}
pub fn hint(e: &Expr, db: &Database) -> Option<Kind> {
    if let Some(col) = syntax::column(e) {
        let qualifier = if let Expr::CompoundIdentifier(ids) = e {
            ids.iter().rev().nth(1).map(syntax::ident)
        } else {
            None
        };
        let candidate = |s: &Schema| s.idx(&col).ok().map(|i| s.columns[i].kind);
        let viewed = |v: &SqlView| v.columns.iter().find(|c| c.name == col).map(|c| c.kind);
        if let Some(n) = &qualifier {
            if let Some(t) = db.tables.get(n) {
                return candidate(&t.schema);
            }
            if let Some(t) = db.external.get(n) {
                return candidate(&t.schema);
            }
            if let Some(v) = db.sql_views.get(n) {
                return viewed(v);
            }
        }
        let mut results = db
            .tables
            .values()
            .filter_map(|t| candidate(&t.schema))
            .chain(db.external.values().filter_map(|t| candidate(&t.schema)))
            .chain(db.sql_views.values().filter_map(viewed));
        let k = results.next()?;
        return results.all(|r| k == r).then_some(k);
    }
    match e {
        Expr::Cast { data_type, .. } => Kind::from_name(&data_type.to_string()).ok(),
        Expr::TypedString(t) => Kind::from_name(&t.data_type.to_string()).ok(),
        Expr::Nested(v) => hint(v, db),
        Expr::CompoundFieldAccess { root, access_chain }
            if matches!(access_chain[..], [ast::AccessExpr::Subscript(_)]) =>
        {
            match hint(root, db)? {
                Kind::TextArray => Some(Kind::Text),
                Kind::IntArray => Some(Kind::I64),
                _ => None,
            }
        }
        Expr::BinaryOp { left, op, .. } => {
            use ast::BinaryOperator::*;
            match op {
                Arrow | HashArrow => Some(
                    hint(left, db)
                        .filter(|k| k.document())
                        .unwrap_or(Kind::Jsonb),
                ),
                LongArrow | HashLongArrow => Some(Kind::Text),
                Question | AtArrow | ArrowAt => Some(Kind::Bool),
                _ => None,
            }
        }
        Expr::Function(_) => {
            let (f, args) = syntax::function(e)?;
            match f.as_str() {
                "jsonb_set" | "mdb_jsonb" => Some(Kind::Jsonb),
                "json_query" | "mdb_json" => Some(Kind::Json),
                "json_exists" => Some(Kind::Bool),
                "array_length" | "cardinality" => Some(Kind::I32),
                "array_to_string" => Some(Kind::Text),
                n if n.starts_with("mdb_value_") => syntax::value_kind(n).ok(),
                "coalesce" | "min" | "max" => args.first().and_then(|v| hint(v, db)),
                _ => None,
            }
        }
        _ => None,
    }
}
fn index(e: &Expr) -> Result<Option<usize>> {
    if let Expr::Value(v) = e
        && let ast::Value::Placeholder(key) = &v.value
    {
        let i = key
            .strip_prefix('$')
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| (1..=65535).contains(n))
            .ok_or_else(|| Error::new("42P02", "invalid parameter index"))?;
        return Ok(Some(i - 1));
    }
    Ok(None)
}
/// The LIMIT and OFFSET of a statement and its subqueries.
struct RowCounts(Vec<Expr>);
impl ast::Visitor for RowCounts {
    type Break = ();
    fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> {
        if let Some(ast::LimitClause::LimitOffset { limit, offset, .. }) = &q.limit_clause {
            self.0.extend(limit.clone());
            self.0.extend(offset.as_ref().map(|o| o.value.clone()));
        }
        ControlFlow::Continue(())
    }
}
pub fn infer(sql: &Sql, db: &Database, requested: &[Option<Kind>]) -> Result<Vec<Kind>> {
    let Some(s) = sql.statement() else {
        return Ok(vec![]);
    };
    let mut slots = requested.to_vec();
    let pgq = if db.graphs.is_empty() {
        Default::default()
    } else {
        crate::graph::pattern::hints(s, db)?
    };
    let infer_column = |e: &Expr| {
        syntax::column(e)
            .and_then(|c| pgq.output.get(&c).copied().flatten())
            .or_else(|| hint(e, db))
    };
    let mut expect = |e: &Expr, kind: Option<Kind>| -> Result<()> {
        if let Some(i) = index(e)? {
            if i >= slots.len() {
                slots.resize(i + 1, None)
            }
            if slots[i].is_none() {
                slots[i] = kind
            }
        }
        Ok(())
    };
    for (expr, ty) in &pgq.params {
        expect(expr, Some(*ty))?;
    }
    match s {
        Statement::Insert(i) => {
            let table = &db.table(&target(&i.table)?)?.schema;
            let ids = insert_columns(table, &i.columns)?;
            if let Some(query) = &i.source
                && let SetExpr::Values(values) = query.body.as_ref()
            {
                for row in &values.rows {
                    for (e, k) in row.iter().zip(&ids) {
                        expect(e, Some(table.columns[*k].kind))?
                    }
                }
            }
            if let Some(ast::OnInsert::OnConflict(on)) = &i.on
                && let ast::OnConflictAction::DoUpdate(update) = &on.action
            {
                for a in &update.assignments {
                    if let AssignmentTarget::ColumnName(n) = &a.target {
                        let column = table.idx(&syntax::name(n)?)?;
                        expect(&a.value, Some(table.columns[column].kind))?
                    }
                }
            }
        }
        Statement::Update(u) => {
            let table = &db.table(&table(&u.table.relation)?)?.schema;
            for a in &u.assignments {
                if let AssignmentTarget::ColumnName(n) = &a.target {
                    expect(
                        &a.value,
                        Some(table.columns[table.idx(&syntax::name(n)?)?].kind),
                    )?
                }
            }
        }
        _ => (),
    }
    let mut counts = RowCounts(vec![]);
    let _ = s.visit(&mut counts);
    for e in &counts.0 {
        expect(e, Some(Kind::I64))?
    }
    let visit = ast::visit_expressions(s, |e| {
        let result = (|| -> Result<()> {
            expect(e, None)?;
            match e {
                Expr::Cast {
                    expr, data_type, ..
                } => expect(expr, Kind::from_name(&data_type.to_string()).ok())?,
                Expr::BinaryOp { left, op, right } => {
                    use ast::BinaryOperator::*;
                    expect(
                        right,
                        match op {
                            Arrow | LongArrow | HashArrow | HashLongArrow | Question => {
                                Some(Kind::Text)
                            }
                            AtArrow | ArrowAt => Some(Kind::Jsonb),
                            _ => infer_column(left),
                        },
                    )?;
                    expect(left, infer_column(right))?;
                }
                Expr::AnyOp { left, right, .. } => {
                    let right = match right.as_ref() {
                        Expr::Nested(e) => e,
                        e => e,
                    };
                    expect(
                        right,
                        match infer_column(left) {
                            Some(Kind::I32 | Kind::I64) => Some(Kind::IntArray),
                            Some(Kind::Text) => Some(Kind::TextArray),
                            _ => None,
                        },
                    )?;
                    expect(
                        left,
                        match infer_column(right) {
                            Some(Kind::IntArray) => Some(Kind::I64),
                            Some(Kind::TextArray) => Some(Kind::Text),
                            _ => None,
                        },
                    )?;
                }
                Expr::Function(f) => {
                    if let ast::FunctionArguments::List(list) = &f.args
                        && f.name.to_string().eq_ignore_ascii_case("make_interval")
                    {
                        for arg in &list.args {
                            if let ast::FunctionArg::ExprNamed {
                                name,
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } = arg
                            {
                                let secs = name.to_string().eq_ignore_ascii_case("secs");
                                expect(e, Some(if secs { Kind::F64 } else { Kind::I32 }))?;
                            }
                        }
                    }
                }
                _ => (),
            }
            Ok(())
        })();
        if let Err(e) = result {
            ControlFlow::Break(e)
        } else {
            ControlFlow::Continue(())
        }
    });
    if let ControlFlow::Break(e) = visit {
        return Err(e);
    }
    for (expr, ty) in &pgq.params {
        if let Some(i) = index(expr)?
            && slots[i] != Some(*ty)
        {
            return Err(Error::new(
                "42804",
                "graph parameter type does not match the property",
            ));
        }
    }
    Ok(slots.into_iter().map(|k| k.unwrap_or(Kind::Text)).collect())
}

pub fn typed(v: &Value, kind: Kind) -> Result<Expr> {
    let inner = match v {
        Value::Null => Expr::Value(ast::Value::Null.into()),
        Value::Bool(v) => Expr::Value(ast::Value::Boolean(*v).into()),
        _ => literal(v.to_string()),
    };
    if kind == Kind::Text && v != &Value::Null {
        return Ok(inner);
    }
    let ty = match kind {
        Kind::Decimal(p, r) => format!("DECIMAL({p},{r})"),
        Kind::U64 => "DECIMAL(20,0)".into(),
        _ => kind.sql().into(),
    };
    let data_type = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(&ty)
        .map_err(Error::internal)?
        .parse_data_type()
        .map_err(Error::internal)?;
    Ok(Expr::Cast {
        kind: ast::CastKind::Cast,
        expr: Box::new(inner),
        data_type,
        format: None,
    })
}
pub fn bind<V: VisitMut>(sql: &mut V, params: &[(Kind, Value)]) -> Result<()> {
    let visit = ast::visit_expressions_mut(sql, |e| {
        let result = (|| -> Result<()> {
            if let Some(i) = index(e)? {
                let (kind, v) = params
                    .get(i)
                    .ok_or_else(|| Error::new("42P02", format!("missing parameter {}", i + 1)))?;
                *e = typed(v, *kind)?;
            }
            Ok(())
        })();
        match result {
            Ok(()) => ControlFlow::Continue(()),
            Err(e) => ControlFlow::Break(e),
        }
    });
    if let ControlFlow::Break(e) = visit {
        return Err(e);
    }
    Ok(())
}
