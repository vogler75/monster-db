//! Materialize changes on the leader. A write command contains typed row
//! versions and keys, never a statement for followers to execute.
use super::{
    params, query,
    syntax::{self, Sql},
};
use crate::{
    engine::{Change, Database, MAX_COMMAND, MAX_MUTATIONS, Mutation},
    error::{Error, Result},
    ingest::{self, Points},
    schema::{Key, Schema},
    table::Table,
    value::{self, Kind, Output, Row, Value},
};
use sqlparser::ast::{
    self, AssignmentTarget, Expr, FromTable, Ident, SelectItem, SetExpr, Statement, TableWithJoins,
};
use std::collections::{BTreeMap, BTreeSet};

fn expr_literal(expr: &Expr, kind: Kind) -> Result<Value> {
    use ast::Value as V;
    match expr {
        Expr::Value(v) => match &v.value {
            V::Null => Ok(Value::Null),
            V::Number(n, _) => kind.parse(&n.to_string()),
            V::Boolean(b) => kind.cast(Value::Bool(*b)),
            _ => kind.parse(
                &v.value
                    .clone()
                    .into_string()
                    .ok_or_else(|| Error::invalid("expected a literal"))?,
            ),
        },
        Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } if matches!(expr.as_ref(), Expr::Value(_)) => kind.parse(&format!("-{expr}")),
        Expr::UnaryOp {
            op: ast::UnaryOperator::Plus,
            expr,
        }
        | Expr::Nested(expr) => expr_literal(expr, kind),
        Expr::TypedString(t) => {
            let v = Kind::from_name(&t.data_type.to_string())?.parse(
                &t.value
                    .value
                    .clone()
                    .into_string()
                    .ok_or_else(|| Error::invalid("invalid typed literal"))?,
            )?;
            kind.cast(v)
        }
        Expr::Cast {
            expr, data_type, ..
        } => kind.cast(expr_literal(
            expr,
            Kind::from_name(&data_type.to_string())?,
        )?),
        Expr::Function(f)
            if f.name.to_string().eq_ignore_ascii_case("now")
                && syntax::function(expr).is_some_and(|(_, a)| a.is_empty()) =>
        {
            kind.cast(Value::Time(value::now()))
        }
        _ => Err(Error::unsupported(
            "expected a literal, parameter or cast in VALUES, use INSERT SELECT for expressions",
        )),
    }
}

fn duplicate() -> Error {
    Error::new("23505", "duplicate primary key")
}
fn unique(rows: &mut BTreeMap<Key, Row>, key: Key, row: Row) -> Result<()> {
    if rows.insert(key, row).is_some() {
        return Err(duplicate());
    }
    Ok(())
}
fn ensure_mutable(s: &Schema, transaction: bool, insert: bool) -> Result<()> {
    if s.series && transaction {
        return Err(Error::new("25001", "time-series writes require autocommit"));
    }
    if s.series && !insert {
        return Err(Error::unsupported(
            "write a new point to change time-series fields",
        ));
    }
    Ok(())
}
fn query_ast(
    from: TableWithJoins,
    projection: Vec<SelectItem>,
    predicate: Option<Expr>,
) -> Result<Statement> {
    let Sql::Standard(mut stmt) = syntax::one("SELECT * FROM placeholder")? else {
        unreachable!()
    };
    let Statement::Query(q) = stmt.as_mut() else {
        unreachable!()
    };
    let SetExpr::Select(select) = q.body.as_mut() else {
        unreachable!()
    };
    select.from = vec![from];
    select.projection = projection;
    select.selection = predicate;
    Ok(*stmt)
}
fn relation(s: &Schema) -> Result<TableWithJoins> {
    let Sql::Standard(stmt) = syntax::one("SELECT * FROM placeholder")? else {
        unreachable!()
    };
    let Statement::Query(q) = *stmt else {
        unreachable!()
    };
    let SetExpr::Select(mut select) = *q.body else {
        unreachable!()
    };
    let mut t = select.from.remove(0);
    if let ast::TableFactor::Table { name, .. } = &mut t.relation {
        *name = ast::ObjectName::from(Ident::with_quote('"', &s.name))
    }
    Ok(t)
}

async fn returning(
    db: &Database,
    s: &Schema,
    projection: Option<&[SelectItem]>,
    rows: impl Iterator<Item = &Mutation>,
    describe: bool,
) -> Result<Output> {
    let Some(projection) = projection else {
        return Ok(Output::default());
    };
    let mut db = db.clone();
    let mut t = Table::new(s.clone());
    for r in rows {
        t.put(&r.key, r.row.clone(), 1)?
    }
    db.tables.insert(s.name.clone(), t);
    query::execute(
        &db,
        query_ast(relation(s)?, projection.to_owned(), None)?,
        MAX_MUTATIONS,
        describe,
    )
    .await
}

pub async fn describe(db: &Database, stmt: &Statement) -> Result<Output> {
    let (name, items) = match stmt {
        Statement::Insert(i) => (params::target(&i.table)?, i.returning.as_deref()),
        Statement::Update(u) => (params::table(&u.table.relation)?, u.returning.as_deref()),
        Statement::Delete(d) => (
            params::table(&deleted(d)?.relation)?,
            d.returning.as_deref(),
        ),
        _ => return Ok(Output::default()),
    };
    returning(
        db,
        &db.table(&name)?.schema,
        items,
        std::iter::empty(),
        true,
    )
    .await
}

async fn insert(
    db: &Database,
    i: ast::Insert,
    tx: bool,
    policy: Option<&crate::active::Policy>,
) -> Result<(Output, Change)> {
    if i.on.is_some() || i.overwrite || i.ignore || i.or.is_some() {
        return Err(Error::unsupported("only plain INSERT is supported"));
    }
    let table = db.table(&params::target(&i.table)?)?;
    let s = &table.schema;
    ensure_mutable(s, tx, true)?;
    let cols = params::insert_columns(s, &i.columns)?;
    let q = i
        .source
        .ok_or_else(|| Error::syntax("missing INSERT source"))?;
    let mut rows = vec![];
    if let SetExpr::Values(v) = q.body.as_ref() {
        if v.rows.len() > MAX_MUTATIONS {
            return Err(Error::limit("too many insert rows"));
        }
        for row in &v.rows {
            if row.len() != cols.len() {
                return Err(Error::syntax("wrong number of values"));
            }
            let values = row
                .iter()
                .zip(&cols)
                .map(|(e, &i)| Ok((i, expr_literal(e, s.columns[i].kind)?)))
                .collect::<Result<Vec<_>>>()?;
            rows.push(values);
        }
    } else {
        let result = query::execute(db, Statement::Query(q), MAX_MUTATIONS, false).await?;
        if result.truncated {
            return Err(Error::limit("INSERT SELECT exceeds commit limit"));
        }
        if result.fields.len() != cols.len() {
            return Err(Error::syntax("wrong number of columns"));
        }
        for row in result.rows {
            rows.push(
                row.into_iter()
                    .zip(&cols)
                    .map(|(value, &i)| Ok((i, s.columns[i].kind.cast(value)?)))
                    .collect::<Result<Vec<_>>>()?,
            );
        }
    }
    let count = rows.len();
    if policy.is_some() && s.series {
        if i.returning.is_some() {
            return Err(Error::unsupported(
                "RETURNING cannot predict a concurrently merged measurement",
            ));
        }
        let change = crate::active::observations(s, rows)?;
        return Ok((
            Output {
                tag: format!("INSERT 0 {count}"),
                ..Default::default()
            },
            change,
        ));
    }
    let changes = if s.series {
        ingest::merge_batch(Some(table), s, rows)?
    } else {
        if rows.len().saturating_mul(s.columns.len()) > MAX_COMMAND / std::mem::size_of::<Value>() {
            return Err(Error::limit("commit too large"));
        }
        let mut points = Points::new();
        for values in rows {
            let mut row = vec![Value::Null; s.columns.len()];
            for (i, v) in values {
                row[i] = v
            }
            let key = s.key(&row)?;
            if table.exists(&key)? {
                return Err(duplicate());
            }
            unique(&mut points, key, row)?;
        }
        ingest::mutations(s, points)?
    };
    for m in &changes {
        db.check_view_tags(&s.name, m.row.as_deref().unwrap())?
    }
    let mut out = returning(db, s, i.returning.as_deref(), changes.iter(), false).await?;
    out.tag = format!("INSERT 0 {count}");
    Ok((out, Change::write(s, changes)))
}
fn deleted(d: &ast::Delete) -> Result<&TableWithJoins> {
    let (FromTable::WithFromKeyword(v) | FromTable::WithoutKeyword(v)) = &d.from;
    if v.len() != 1 || d.using.is_some() || d.limit.is_some() || !d.order_by.is_empty() {
        return Err(Error::unsupported("expected single-table DELETE"));
    }
    Ok(&v[0])
}
async fn modify(db: &Database, stmt: Statement, tx: bool) -> Result<(Output, Change)> {
    let (from, assignments, selection, items, delete) = match stmt {
        Statement::Update(u) if u.from.is_none() && u.limit.is_none() && u.order_by.is_empty() => {
            (u.table, u.assignments, u.selection, u.returning, false)
        }
        Statement::Delete(d) => (deleted(&d)?.clone(), vec![], d.selection, d.returning, true),
        _ => return Err(Error::unsupported("expected single-table UPDATE or DELETE")),
    };
    if !from.joins.is_empty() {
        return Err(Error::unsupported("joins in UPDATE/DELETE"));
    }
    let table = db.table(&params::table(&from.relation)?)?;
    let s = &table.schema;
    ensure_mutable(s, tx, false)?;
    // Evaluate every RHS against the same original row before changing any column.
    let mut projection = s
        .columns
        .iter()
        .map(|c| SelectItem::UnnamedExpr(Expr::Identifier(Ident::with_quote('"', &c.name))))
        .collect::<Vec<_>>();
    let mut ids = vec![];
    for a in assignments {
        let AssignmentTarget::ColumnName(col) = a.target else {
            return Err(Error::unsupported("tuple assignment"));
        };
        let id = s.idx(&syntax::name(&col)?)?;
        if ids.contains(&id) {
            return Err(Error::new("42701", "column assigned twice"));
        }
        if s.columns[id].generated.is_some() {
            return Err(Error::new("428C9", "cannot assign generated column"));
        }
        ids.push(id);
        projection.push(SelectItem::ExprWithAlias {
            expr: a.value,
            alias: Ident::new(format!("__mdb_assignment_{id}")),
        });
    }
    let old = query::execute(
        db,
        query_ast(from, projection, selection)?,
        MAX_MUTATIONS,
        false,
    )
    .await?;
    if old.truncated {
        return Err(Error::limit("statement exceeds write limit"));
    }
    let mut removed = BTreeSet::new();
    let mut inserted = BTreeMap::new();
    let mut returned = vec![];
    let count = old.rows.len();
    for mut row in old.rows {
        let values = row.split_off(s.columns.len());
        let key = s.key(&row)?;
        removed.insert(key.clone());
        if delete {
            if items.is_some() {
                returned.push(Mutation {
                    key,
                    row: Some(row.into()),
                })
            }
        } else {
            for (&i, v) in ids.iter().zip(values) {
                row[i] = s.columns[i].kind.cast(v)?
            }
            s.complete(&mut row)?;
            db.check_view_tags(&s.name, &row)?;
            unique(&mut inserted, s.key(&row)?, row)?;
        }
    }
    let mut changes = vec![];
    let prior = table.prior(inserted.keys().filter(|k| !removed.contains(k)))?;
    for (key, row) in inserted {
        if !removed.remove(&key) && table.exists_with(&prior, &key) {
            return Err(duplicate());
        }
        let m = Mutation {
            key,
            row: Some(row.into()),
        };
        if items.is_some() {
            returned.push(m.clone())
        }
        changes.push(m);
    }
    changes.extend(removed.into_iter().map(|key| Mutation { key, row: None }));
    let mut out = returning(db, s, items.as_deref(), returned.iter(), false).await?;
    out.tag = format!("{} {count}", if delete { "DELETE" } else { "UPDATE" });
    Ok((out, Change::write(s, changes)))
}

pub async fn prepare(
    db: &Database,
    stmt: &Statement,
    bindings: &[(Kind, Value)],
    tx: bool,
    policy: Option<&crate::active::Policy>,
) -> Result<(Output, Change)> {
    let mut stmt = stmt.clone();
    params::bind(&mut stmt, bindings)?;
    let (out, change) = match stmt {
        Statement::Insert(i) => insert(db, i, tx, policy).await?,
        s => modify(db, s, tx).await?,
    };
    if let Change::Write { rows, .. } = &change
        && rows.iter().map(Mutation::bytes).sum::<usize>() > MAX_COMMAND
    {
        return Err(Error::limit("statement exceeds write limit"));
    }
    Ok((out, change))
}
