//! Materialize changes on the leader. A write command contains typed row
//! versions and keys, never a statement for followers to execute.
use super::{
    constraints, direct, params, query,
    session::Backend,
    syntax::{self, Sql},
    types,
};
use crate::{
    engine::{Change, Database, MAX_COMMAND, MAX_DELETES, MAX_MUTATIONS, Mutation},
    error::{Error, Result},
    ingest::{self, Points},
    schema::{Column, Extras, Fill, Key, Schema},
    table::Table,
    value::{self, Kind, Output, Row, Value},
};
use sqlparser::ast::{
    self, AssignmentTarget, Expr, FromTable, Ident, SelectItem, SetExpr, Statement, TableWithJoins,
};
use std::collections::{BTreeMap, BTreeSet};

/// A clock function without arguments.
fn clock(e: &Expr) -> Option<String> {
    let Expr::Function(f) = e else { return None };
    let empty = match &f.args {
        ast::FunctionArguments::None => true,
        ast::FunctionArguments::List(l) => l.args.is_empty(),
        _ => false,
    };
    empty.then(|| f.name.to_string().to_lowercase())
}
pub(super) fn is_clock(e: &Expr) -> bool {
    current_time(e)
        || matches!(
            clock(e).as_deref(),
            Some("clock_timestamp" | "statement_timestamp")
        )
}
/// Whether the value of an expression depends on a clock.
pub(super) fn has_clock(e: &Expr) -> bool {
    ast::visit_expressions(e, |e| match is_clock(e) {
        true => std::ops::ControlFlow::Break(()),
        false => std::ops::ControlFlow::Continue(()),
    })
    .is_break()
}
/// Whether an expression is the start of the transaction.
pub(super) fn current_time(e: &Expr) -> bool {
    matches!(
        clock(e).as_deref(),
        Some("now" | "current_timestamp" | "transaction_timestamp" | "localtimestamp")
    )
}
/// Evaluate a literal, a cast of one or a clock. Other expressions give none.
fn constant(expr: &Expr, kind: Kind) -> Result<Option<Value>> {
    use ast::Value as V;
    Ok(Some(match expr {
        Expr::Value(v) => match &v.value {
            V::Null => Value::Null,
            V::Number(n, _) => kind.parse(&n.to_string())?,
            V::Boolean(b) => kind.cast(Value::Bool(*b))?,
            V::HexStringLiteral(_) | V::Placeholder(_) => return Ok(None),
            _ => kind.parse(
                &v.value
                    .clone()
                    .into_string()
                    .ok_or_else(|| Error::invalid("expected a literal"))?,
            )?,
        },
        Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } if matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, V::Number(..))) => {
            kind.parse(&format!("-{expr}"))?
        }
        Expr::UnaryOp {
            op: ast::UnaryOperator::Plus,
            expr,
        }
        | Expr::Nested(expr) => return constant(expr, kind),
        Expr::TypedString(t) => {
            let v = Kind::from_name(&t.data_type.to_string())?.parse(
                &t.value
                    .value
                    .clone()
                    .into_string()
                    .ok_or_else(|| Error::invalid("invalid typed literal"))?,
            )?;
            kind.cast(v)?
        }
        Expr::Cast {
            expr, data_type, ..
        } => match constant(expr, Kind::from_name(&data_type.to_string())?)? {
            Some(v) => kind.cast(v)?,
            None => return Ok(None),
        },
        e if current_time(e) => kind.cast(Value::Time(types::now()))?,
        e if clock(e).is_some_and(|f| f == "clock_timestamp" || f == "statement_timestamp") => {
            kind.cast(Value::Time(value::now()))?
        }
        _ => return Ok(None),
    }))
}
pub(super) fn expr_literal(expr: &Expr, kind: Kind) -> Result<Value> {
    constant(expr, kind)?
        .ok_or_else(|| Error::unsupported("expected a literal, a parameter or a cast"))
}
fn is_default(e: &Expr) -> bool {
    matches!(e, Expr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("default"))
}
fn quoted(name: &str) -> Ident {
    Ident::with_quote('"', name)
}
/// The value of a column without one of its own, except for identity columns.
pub(crate) fn default(c: &Column) -> Result<Value> {
    match &c.default {
        Some(Fill::Literal(s)) => c.kind.parse(s),
        Some(Fill::Now) => Ok(Value::Time(types::now())),
        // PostgreSQL rounds the fraction in the cast to an integer.
        Some(Fill::Epoch) => c.kind.cast(Value::Int(
            (types::now() + 500_000_000).div_euclid(1_000_000_000),
        )),
        Some(Fill::Identity { .. }) | None => Ok(Value::Null),
    }
}
fn fixed(c: &Column) -> Error {
    Error::new(
        "428C9",
        format!("column {} is always an identity column", c.name),
    )
}

/// Column values of a new row. None stands for the default.
type Cells = Vec<(usize, Option<Value>)>;

/// Evaluate one row of `VALUES`.
async fn values(db: &Database, s: &Schema, row: &[Expr], cols: &[usize]) -> Result<Cells> {
    let mut out = Vec::with_capacity(cols.len());
    let mut open = vec![];
    for (e, &i) in row.iter().zip(cols) {
        if is_default(e) {
            out.push((i, None));
            continue;
        }
        let v = constant(e, s.columns[i].kind)?;
        if v.is_none() {
            open.push((out.len(), e));
        }
        out.push((i, Some(v.unwrap_or_default())));
    }
    if open.is_empty() {
        return Ok(out);
    }
    let projection = open
        .iter()
        .enumerate()
        .map(|(n, (_, e))| SelectItem::ExprWithAlias {
            expr: (*e).clone(),
            alias: Ident::new(format!("__mdb_value_{n}")),
        })
        .collect();
    let mut stmt = query_ast(vec![], projection, None)?;
    // Without a table there is exactly one row.
    if let Statement::Query(q) = &mut stmt {
        q.order_by = None;
    }
    let result = query::execute(db, stmt, 1, false).await?;
    let [found] = &result.rows[..] else {
        return Err(Error::internal("expected one row of values"));
    };
    for ((at, _), v) in open.iter().zip(found) {
        let (i, slot) = &mut out[*at];
        *slot = Some(s.columns[*i].kind.cast(v.clone())?);
    }
    Ok(out)
}

/// Replace the side of a comparison that needs no row with its value, such as
/// `to_timestamp(0)`. Everything else stays as it is.
async fn fixed_time(db: &Database, mut e: Expr) -> Result<Expr> {
    let Expr::BinaryOp { left, right, .. } = &mut e else {
        return Ok(e);
    };
    let column = |e: &Expr| matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
    let side = match (column(left), column(right)) {
        (true, false) => right,
        (false, true) => left,
        _ => return Ok(e),
    };
    if constant(side, Kind::Time).is_ok_and(|v| v.is_some()) {
        return Ok(e);
    }
    let item = SelectItem::UnnamedExpr((**side).clone());
    let mut stmt = query_ast(vec![], vec![item], None)?;
    if let Statement::Query(q) = &mut stmt {
        q.order_by = None;
    }
    let result = query::execute(db, stmt, 1, false).await?;
    if let Some(v @ Value::Time(_)) = result.rows.first().and_then(|r| r.first()) {
        **side = params::typed(v, Kind::Time)?;
    }
    Ok(e)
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
    from: Vec<TableWithJoins>,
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
    select.from = from;
    select.projection = projection;
    select.selection = predicate;
    Ok(*stmt)
}
pub(super) fn relation(s: &Schema) -> Result<TableWithJoins> {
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
    let mut plain = s.clone();
    plain.extras = Extras::default();
    let mut t = Table::new(plain);
    for r in rows {
        t.put(&r.key, r.row.clone(), 1)?
    }
    db.tables.insert(s.name.clone(), t);
    query::execute(
        &db,
        query_ast(vec![relation(s)?], projection.to_owned(), None)?,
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

/// What an INSERT does with a row whose key exists already.
enum Conflict {
    Fail,
    Skip,
    Update(Box<ast::DoUpdate>),
}
fn conflict(s: &Schema, on: Option<ast::OnInsert>) -> Result<Conflict> {
    let Some(on) = on else {
        return Ok(Conflict::Fail);
    };
    let ast::OnInsert::OnConflict(on) = on else {
        return Err(Error::unsupported("use INSERT ... ON CONFLICT"));
    };
    if s.series {
        return Err(Error::unsupported(
            "a time series replaces the values of an existing point, use a plain INSERT",
        ));
    }
    match &on.conflict_target {
        None if matches!(on.action, ast::OnConflictAction::DoNothing) => (),
        Some(ast::ConflictTarget::Columns(names)) => {
            let mut target = names
                .iter()
                .map(|n| s.idx(&syntax::ident(n)))
                .collect::<Result<Vec<_>>>()?;
            let mut key = s.primary.clone();
            target.sort_unstable();
            key.sort_unstable();
            if target != key {
                return Err(Error::new(
                    "42P10",
                    "the columns of ON CONFLICT must be the primary key",
                ));
            }
        }
        Some(ast::ConflictTarget::OnConstraint(name)) => {
            let name = syntax::name(name)?;
            if name != s.key_name() {
                return Err(Error::new(
                    "42704",
                    format!("constraint {name} is not the primary key of {}", s.name),
                ));
            }
        }
        None => {
            return Err(Error::syntax("ON CONFLICT DO UPDATE requires a target"));
        }
    }
    Ok(match on.action {
        ast::OnConflictAction::DoNothing => Conflict::Skip,
        ast::OnConflictAction::DoUpdate(update) => Conflict::Update(Box::new(update)),
    })
}
/// An existing row and the one proposed for its key.
struct Pair {
    key: Key,
    old: Row,
    new: Row,
}
fn assigned(s: &Schema, assignments: &[ast::Assignment]) -> Result<Vec<usize>> {
    let mut ids = vec![];
    for a in assignments {
        let AssignmentTarget::ColumnName(col) = &a.target else {
            return Err(Error::unsupported("tuple assignment"));
        };
        let id = s.idx(&syntax::name(col)?)?;
        let c = &s.columns[id];
        if ids.contains(&id) {
            return Err(Error::new("42701", "column assigned twice"));
        }
        if c.generated.is_some() {
            return Err(Error::new("428C9", "cannot assign generated column"));
        }
        if c.default == Some(Fill::Identity { always: true }) {
            return Err(fixed(c));
        }
        ids.push(id);
    }
    Ok(ids)
}
/// Outside of subqueries, a plain column name means the existing row.
struct Qualify<'a> {
    target: &'a str,
    depth: usize,
}
impl ast::VisitorMut for Qualify<'_> {
    type Break = ();
    fn pre_visit_query(&mut self, _: &mut ast::Query) -> std::ops::ControlFlow<()> {
        self.depth += 1;
        std::ops::ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut ast::Query) -> std::ops::ControlFlow<()> {
        self.depth -= 1;
        std::ops::ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, e: &mut Expr) -> std::ops::ControlFlow<()> {
        if let Expr::Identifier(i) = e
            && self.depth == 0
        {
            *e = Expr::CompoundIdentifier(vec![quoted(self.target), i.clone()]);
        }
        std::ops::ControlFlow::Continue(())
    }
}
/// Apply `DO UPDATE` to each pair. Rows that its WHERE excludes are left out.
async fn update_pairs(
    db: &Database,
    s: &Schema,
    alias: Option<String>,
    update: ast::DoUpdate,
    pairs: Vec<Pair>,
) -> Result<Vec<(Key, Row)>> {
    enum From {
        Old(usize),
        New(usize),
        Constant(Value),
    }
    let ids = assigned(s, &update.assignments)?;
    if ids.iter().any(|i| s.primary.contains(i)) {
        return Err(Error::unsupported("DO UPDATE cannot change the key"));
    }
    let target = alias.unwrap_or_else(|| s.name.clone());
    let source = |e: &Expr, kind: Kind, c: &Column| -> Result<Option<From>> {
        Ok(match e {
            e if is_default(e) => Some(From::Constant(default(c)?)),
            Expr::Identifier(i) => Some(From::Old(s.idx(&syntax::ident(i))?)),
            Expr::CompoundIdentifier(p) if p.len() == 2 => {
                let i = s.idx(&syntax::ident(&p[1]))?;
                match syntax::ident(&p[0]) {
                    t if t == target => Some(From::Old(i)),
                    t if t == "excluded" => Some(From::New(i)),
                    t => return Err(Error::missing(&t)),
                }
            }
            e => constant(e, kind)?.map(From::Constant),
        })
    };
    let simple = ids
        .iter()
        .zip(&update.assignments)
        .map(|(&i, a)| source(&a.value, s.columns[i].kind, &s.columns[i]))
        .collect::<Result<Option<Vec<_>>>>()?;
    if let (Some(sources), None) = (simple, &update.selection) {
        return pairs
            .into_iter()
            .map(|p| {
                let mut row = p.old.clone();
                for (&i, from) in ids.iter().zip(&sources) {
                    row[i] = s.columns[i].kind.cast(match from {
                        From::Old(c) => p.old[*c].clone(),
                        From::New(c) => p.new[*c].clone(),
                        From::Constant(v) => v.clone(),
                    })?;
                }
                Ok((p.key, row))
            })
            .collect();
    }
    // Join the two versions of the rows in a private copy of the database.
    let mut plain = s.clone();
    plain.extras = Extras::default();
    let (mut old, mut new) = (Table::new(plain.clone()), Table::new(plain));
    let mut rows = BTreeMap::new();
    for p in pairs {
        old.put(&p.key, Some(p.old.clone().into()), 1)?;
        new.put(&p.key, Some(p.new.into()), 1)?;
        rows.insert(p.key, p.old);
    }
    let mut db = db.clone();
    // Subqueries still see all rows of the table under its own name.
    const EXISTING: &str = "__mdb_existing";
    db.tables.insert(EXISTING.into(), old);
    db.tables.insert("excluded".into(), new);
    let qualify = |e: &mut Expr| {
        let _ = ast::VisitMut::visit(
            e,
            &mut Qualify {
                target: &target,
                depth: 0,
            },
        );
    };
    let column =
        |t: &str, i: usize| Expr::CompoundIdentifier(vec![quoted(t), quoted(&s.columns[i].name)]);
    let on = s
        .primary
        .iter()
        .map(|&i| format!("{} = {}", column(&target, i), column("excluded", i)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let template = format!(
        "SELECT * FROM {EXISTING} AS {} INNER JOIN excluded ON {on}",
        quoted(&target)
    );
    let Sql::Standard(stmt) = syntax::one(&template)? else {
        return Err(Error::internal("invalid upsert"));
    };
    let Statement::Query(q) = *stmt else {
        return Err(Error::internal("invalid upsert"));
    };
    let SetExpr::Select(select) = *q.body else {
        return Err(Error::internal("invalid upsert"));
    };
    let mut projection = s
        .primary
        .iter()
        .map(|&i| SelectItem::ExprWithAlias {
            expr: column(&target, i),
            alias: Ident::new(format!("__mdb_key_{i}")),
        })
        .collect::<Vec<_>>();
    for (&i, a) in ids.iter().zip(update.assignments) {
        let mut expr = a.value;
        if is_default(&expr) {
            expr = params::typed(&default(&s.columns[i])?, s.columns[i].kind)?;
        } else {
            qualify(&mut expr);
        }
        projection.push(SelectItem::ExprWithAlias {
            expr,
            alias: Ident::new(format!("__mdb_assignment_{i}")),
        });
    }
    let mut selection = update.selection;
    if let Some(e) = &mut selection {
        qualify(e);
    }
    let out = query::execute(
        &db,
        query_ast(select.from, projection, selection)?,
        MAX_MUTATIONS,
        false,
    )
    .await?;
    let mut updated = vec![];
    for mut key in out.rows {
        let values = key.split_off(s.primary.len());
        let mut row = vec![Value::Null; s.columns.len()];
        for (&i, v) in s.primary.iter().zip(key) {
            row[i] = s.columns[i].kind.cast(v)?;
        }
        let key = s.key(&row)?;
        let mut row = rows
            .remove(&key)
            .ok_or_else(|| Error::internal("unknown row in upsert"))?;
        for (&i, v) in ids.iter().zip(values) {
            row[i] = s.columns[i].kind.cast(v)?;
        }
        updated.push((key, row));
    }
    Ok(updated)
}
/// Fill in defaults and take new numbers for identity columns.
async fn complete(
    backend: &dyn Backend,
    db: &Database,
    s: &Schema,
    rows: Vec<Cells>,
    changes: &mut Vec<Change>,
) -> Result<Vec<Row>> {
    let defaults = s.columns.iter().map(default).collect::<Result<Vec<_>>>()?;
    let mut out = Vec::with_capacity(rows.len());
    let mut open = BTreeMap::<usize, Vec<usize>>::new();
    for (n, cells) in rows.into_iter().enumerate() {
        let mut row = defaults.clone();
        let mut given = vec![false; row.len()];
        for (i, v) in cells {
            if let Some(v) = v {
                if s.columns[i].default == Some(Fill::Identity { always: true }) {
                    return Err(fixed(&s.columns[i]));
                }
                row[i] = v;
                given[i] = true;
            }
        }
        for (i, c) in s.columns.iter().enumerate() {
            if c.identity() && !given[i] {
                open.entry(i).or_default().push(n);
            }
        }
        out.push(row);
    }
    for (column, rows) in open {
        let first = backend
            .numbers(&db.name, &s.id, column, rows.len() as i64)
            .await?;
        for (v, n) in (first..).zip(rows) {
            out[n][column] = s.columns[column].kind.cast(Value::Int(v))?;
        }
        changes.push(Change::Issued {
            id: s.id.clone(),
            column,
            first,
        });
    }
    Ok(out)
}

async fn insert(
    backend: &dyn Backend,
    db: &Database,
    i: ast::Insert,
    tx: bool,
    policy: Option<&crate::active::Policy>,
) -> Result<(Output, Vec<Change>)> {
    if i.overwrite || i.ignore || i.or.is_some() {
        return Err(Error::unsupported("only plain INSERT is supported"));
    }
    let table = db.table(&params::target(&i.table)?)?;
    let s = &table.schema;
    ensure_mutable(s, tx, true)?;
    let conflict = conflict(s, i.on)?;
    let cols = params::insert_columns(s, &i.columns)?;
    let mut rows: Vec<Cells> = vec![];
    match i.source.as_ref().map(|q| q.body.as_ref()) {
        // INSERT INTO t DEFAULT VALUES
        None => rows.push(vec![]),
        Some(SetExpr::Values(v)) => {
            if v.rows.len() > MAX_MUTATIONS {
                return Err(Error::limit("too many insert rows"));
            }
            for row in &v.rows {
                // Without a list, columns at the end can be left out.
                if row.len() > cols.len() || row.len() < cols.len() && !i.columns.is_empty() {
                    return Err(Error::syntax("wrong number of values"));
                }
                rows.push(values(db, s, row, &cols).await?);
            }
        }
        Some(_) => {
            let q = i.source.expect("source");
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
                        .map(|(value, &i)| Ok((i, Some(s.columns[i].kind.cast(value)?))))
                        .collect::<Result<_>>()?,
                );
            }
        }
    }
    let count = rows.len();
    if s.series {
        let rows = rows
            .into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|(i, v)| (i, v.unwrap_or_default()))
                    .collect()
            })
            .collect::<Vec<Vec<_>>>();
        if policy.is_some() {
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
                vec![change],
            ));
        }
        let changes = ingest::merge_batch(Some(table), s, rows)?;
        for m in &changes {
            db.check_view_tags(&s.name, m.row.as_deref().unwrap())?
        }
        let mut out = returning(db, s, i.returning.as_deref(), changes.iter(), false).await?;
        out.tag = format!("INSERT 0 {count}");
        return Ok((out, vec![Change::write(s, changes)]));
    }
    if rows.len().saturating_mul(s.columns.len()) > MAX_COMMAND / std::mem::size_of::<Value>() {
        return Err(Error::limit("commit too large"));
    }
    let mut changes = vec![];
    let mut points = Points::new();
    // Proposed rows whose key exists.
    let mut pairs = BTreeMap::new();
    for row in complete(backend, db, s, rows, &mut changes).await? {
        let key = s.key(&row)?;
        let twice = points.contains_key(&key);
        if !twice && !table.exists(&key)? {
            points.insert(key, row);
            continue;
        }
        match conflict {
            Conflict::Fail => return Err(duplicate()),
            Conflict::Skip => (),
            Conflict::Update(_) => {
                if twice || pairs.insert(key, row).is_some() {
                    return Err(Error::new(
                        "21000",
                        "ON CONFLICT DO UPDATE cannot affect a row a second time",
                    ));
                }
            }
        }
    }
    if let (Conflict::Update(update), false) = (conflict, pairs.is_empty()) {
        let keys = pairs.keys().collect::<Vec<_>>();
        let old = table.get_many(&keys)?;
        let pairs = pairs
            .into_iter()
            .zip(old)
            .map(|((key, mut new), old)| {
                // Checks and generated columns apply to the proposed row too.
                s.complete(&mut new)?;
                let old = old.ok_or_else(|| Error::internal("missing row"))?;
                Ok(Pair { key, old, new })
            })
            .collect::<Result<Vec<_>>>()?;
        let alias = i.table_alias.map(|a| syntax::ident(&a.alias));
        points.extend(update_pairs(db, s, alias, *update, pairs).await?);
    }
    let count = points.len();
    let rows = ingest::mutations(s, points)?;
    for m in &rows {
        db.check_view_tags(&s.name, m.row.as_deref().unwrap())?
    }
    constraints::check(db, s, rows.iter().filter_map(|m| m.row.as_ref())).await?;
    let mut out = returning(db, s, i.returning.as_deref(), rows.iter(), false).await?;
    out.tag = format!("INSERT 0 {count}");
    changes.push(Change::write(s, rows));
    Ok((out, changes))
}
pub(super) fn deleted(d: &ast::Delete) -> Result<&TableWithJoins> {
    let (FromTable::WithFromKeyword(v) | FromTable::WithoutKeyword(v)) = &d.from;
    if v.len() != 1 || d.using.is_some() || d.limit.is_some() || !d.order_by.is_empty() {
        return Err(Error::unsupported("expected single-table DELETE"));
    }
    Ok(&v[0])
}
/// Find rows by key or index and compute the assignments without the planner.
fn quick(
    table: &Table,
    from: &TableWithJoins,
    ids: &[usize],
    assignments: &[ast::Assignment],
    selection: Option<&Expr>,
    keys_only: bool,
) -> Result<Option<Vec<Row>>> {
    let mut values = vec![];
    for (&i, a) in ids.iter().zip(assignments) {
        if is_default(&a.value) {
            return Ok(None);
        }
        values.push((i, &a.value));
    }
    let Some(assign) = direct::Assign::new(table, from, &values) else {
        return Ok(None);
    };
    let Some(mut rows) = direct::find(table, from, selection, !keys_only)? else {
        return Ok(None);
    };
    for row in &mut rows {
        let values = assign.apply(row)?;
        row.extend(values);
    }
    Ok(Some(rows))
}
async fn modify(db: &Database, stmt: Statement, tx: bool) -> Result<(Output, Vec<Change>)> {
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
    if s.series && delete && !tx {
        let selection = match selection {
            Some(e) => Some(fixed_time(db, e).await?),
            None => None,
        };
        let before = direct::before(s, &from, selection.as_ref()).filter(|_| items.is_none());
        let Some(before) = before else {
            return Err(Error::unsupported(
                "DELETE from a time series requires one condition, a time that all rows are older than",
            ));
        };
        let change = Change::Purge {
            table: s.name.clone(),
            id: s.id.clone(),
            revision: s.revision,
            before,
        };
        return Ok((Output::command("DELETE 0"), vec![change]));
    }
    ensure_mutable(s, tx, false)?;
    let ids = assigned(s, &assignments)?;
    let found = quick(
        table,
        &from,
        &ids,
        &assignments,
        selection.as_ref(),
        delete && items.is_none(),
    )?;
    // Evaluate every RHS against the same original row before changing any column.
    let mut projection = s
        .columns
        .iter()
        .map(|c| SelectItem::UnnamedExpr(Expr::Identifier(Ident::with_quote('"', &c.name))))
        .collect::<Vec<_>>();
    for (&id, a) in ids.iter().zip(assignments) {
        let c = &s.columns[id];
        projection.push(SelectItem::ExprWithAlias {
            expr: if is_default(&a.value) {
                params::typed(&default(c)?, c.kind)?
            } else {
                a.value
            },
            alias: Ident::new(format!("__mdb_assignment_{id}")),
        });
    }
    let rows = match found {
        Some(rows) => rows,
        None => {
            // A deletion needs only the keys, unless it returns rows.
            let keys = delete && items.is_none();
            if keys {
                let mut n = 0;
                projection.retain(|_| {
                    n += 1;
                    s.primary.contains(&(n - 1))
                });
            }
            let limit = if keys { MAX_DELETES } else { MAX_MUTATIONS };
            let query = query_ast(vec![from], projection, selection)?;
            let old = query::execute(db, query, limit, false).await?;
            if old.truncated {
                return Err(Error::limit("statement exceeds write limit"));
            }
            if keys {
                let mut order = s.primary.clone();
                order.sort_unstable();
                let expand = |cells: Row| {
                    let mut row = vec![Value::Null; s.columns.len()];
                    for (&i, v) in order.iter().zip(cells) {
                        row[i] = v;
                    }
                    row
                };
                old.rows.into_iter().map(expand).collect()
            } else {
                old.rows
            }
        }
    };
    let mut removed = BTreeSet::new();
    let mut inserted = BTreeMap::new();
    let mut returned = vec![];
    let count = rows.len();
    for mut row in rows {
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
    constraints::check(db, s, changes.iter().filter_map(|m| m.row.as_ref())).await?;
    let mut out = returning(db, s, items.as_deref(), returned.iter(), false).await?;
    out.tag = format!("{} {count}", if delete { "DELETE" } else { "UPDATE" });
    let mut changes = vec![Change::write(s, changes)];
    if delete {
        constraints::cascade(db, &mut changes)?;
    }
    Ok((out, changes))
}

pub async fn prepare(
    backend: &dyn Backend,
    db: &Database,
    stmt: &Statement,
    bindings: &[(Kind, Value)],
    tx: bool,
    policy: Option<&crate::active::Policy>,
) -> Result<(Output, Vec<Change>)> {
    let mut stmt = stmt.clone();
    params::bind(&mut stmt, bindings)?;
    let (out, changes) = match stmt {
        Statement::Insert(i) => insert(backend, db, i, tx, policy).await?,
        s => modify(db, s, tx).await?,
    };
    let size = |c: &Change| match c {
        Change::Write { rows, .. } => rows
            .iter()
            .filter(|m| m.row.is_some())
            .map(Mutation::bytes)
            .sum(),
        _ => 0,
    };
    if changes.iter().map(size).sum::<usize>() > MAX_COMMAND {
        return Err(Error::limit("statement exceeds write limit"));
    }
    Ok((out, changes))
}
