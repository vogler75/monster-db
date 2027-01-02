use super::{
    dml,
    syntax::{self, Series, Sql},
};
use crate::{
    engine::{Change, Command, Database, MAX_COMMAND, Mutation, State},
    error::{Error, Result},
    influx::names::{self, InfluxName, Target},
    schema::{
        Check, Column, Extras, Fill, Foreign, Index, IndexColumn, Join, Mapping, Projection, Role,
        Schema, View,
    },
    table::Filter,
    value::{Kind, Output, Value},
};
use sqlparser::ast::{
    self, AlterTableOperation, ColumnOption, Expr, ObjectType, Statement, TableConstraint,
};

fn bool_literal(e: &Expr) -> Result<bool> {
    if let Expr::Value(v) = e
        && let ast::Value::Boolean(b) = v.value
    {
        return Ok(b);
    }
    Err(Error::invalid("expected JSON_VALUE policy"))
}
fn projection(e: &Expr, names: &[String], target: Kind) -> Result<Projection> {
    if let Expr::Nested(v) = e {
        return projection(v, names, target);
    }
    let bad = || Error::unsupported("expected a stored JSON_VALUE projection");
    let (f, arguments) = syntax::function(e).ok_or_else(bad)?;
    if arguments.len() != 4 || syntax::value_kind(&f)? != target {
        return Err(Error::invalid(
            "JSON_VALUE must return the declared column type",
        ));
    }
    let src = syntax::column(arguments[0]).ok_or_else(bad)?;
    Ok(Projection {
        source: names
            .iter()
            .position(|v| *v == src)
            .ok_or_else(|| Error::column(&src))?,
        path: syntax::string(arguments[1]).ok_or_else(bad)?,
        error_on_empty: bool_literal(arguments[2])?,
        error_on_error: bool_literal(arguments[3])?,
    })
}
/// A column definition with the constraints that belong to its table.
struct Definition {
    column: Column,
    key: bool,
    extras: Extras,
}
/// Whether an expression is `EXTRACT(EPOCH FROM now())`, also with a cast to an integer.
fn is_epoch(e: &Expr) -> bool {
    match e {
        Expr::Nested(e) => is_epoch(e),
        Expr::Cast {
            expr, data_type, ..
        } => {
            let kind = Kind::from_name(&data_type.to_string());
            matches!(kind, Ok(Kind::I32 | Kind::I64)) && is_epoch(expr)
        }
        Expr::Extract {
            field: ast::DateTimeField::Epoch,
            expr,
            ..
        } => dml::is_clock(expr),
        _ => false,
    }
}
/// The default of a column, or none for `DEFAULT NULL`.
fn fill(e: &Expr, kind: Kind) -> Result<Option<Fill>> {
    // The time of the insert, not of this statement.
    if matches!(kind, Kind::I32 | Kind::I64) && is_epoch(e) {
        return Ok(Some(Fill::Epoch));
    }
    if dml::has_clock(e) {
        let mut inner = e;
        while let Expr::Nested(e) | Expr::Cast { expr: e, .. } = inner {
            inner = e;
        }
        let time = |e: &Expr| match e {
            Expr::Cast { data_type, .. } => Kind::from_name(&data_type.to_string()),
            _ => Ok(Kind::Time),
        };
        if kind != Kind::Time || time(e)? != Kind::Time || !dml::is_clock(inner) {
            return Err(Error::unsupported("DEFAULT with a computed time"));
        }
        return Ok(Some(Fill::Now));
    }
    Ok(match dml::expr_literal(e, kind)? {
        Value::Null => None,
        v => Some(Fill::Literal(v.to_string())),
    })
}
/// A name as PostgreSQL chooses it, with a number if it is taken.
fn choose(extras: &Extras, base: String) -> String {
    let taken = |name: &str| extras.names().any(|n| n == name);
    if !taken(&base) {
        return base;
    }
    (1..)
        .map(|n| format!("{base}{n}"))
        .find(|n| !taken(n))
        .expect("free name")
}
fn add_check(
    extras: &mut Extras,
    name: Option<&ast::Ident>,
    base: String,
    c: &ast::CheckConstraint,
) -> Result<()> {
    if c.enforced == Some(false) {
        return Err(Error::unsupported("CHECK NOT ENFORCED is not supported"));
    }
    let name = name.or(c.name.as_ref()).map(syntax::ident);
    extras.checks.push(Check {
        name: name.unwrap_or_else(|| choose(extras, base)),
        sql: c.expr.to_string(),
    });
    Ok(())
}
/// `names` are the columns of the table itself, `own` its primary key.
fn add_foreign(
    db: &Database,
    extras: &mut Extras,
    (table, names): (&str, &[String]),
    column: usize,
    name: Option<&ast::Ident>,
    f: &ast::ForeignKeyConstraint,
) -> Result<()> {
    use ast::ReferentialAction::{Cascade, NoAction, Restrict};
    let cascade = match f.on_delete {
        None | Some(NoAction | Restrict) => false,
        Some(Cascade) => true,
        _ => {
            return Err(Error::unsupported(
                "ON DELETE supports only CASCADE, RESTRICT and NO ACTION",
            ));
        }
    };
    if !matches!(f.on_update, None | Some(NoAction | Restrict))
        || f.match_kind.is_some()
        || f.characteristics.is_some()
    {
        return Err(Error::unsupported("unsupported foreign key option"));
    }
    let parent = syntax::name(&f.foreign_table)?;
    let target = match &f.referred_columns[..] {
        [] => None,
        [c] => Some(syntax::ident(c)),
        _ => {
            return Err(Error::unsupported(
                "a foreign key must point to a primary key of one column",
            ));
        }
    };
    if parent != table {
        let schema = &db.table(&parent)?.schema;
        if let Some(target) = target
            && schema.referable() != Some(schema.idx(&target)?)
        {
            return Err(Error::new(
                "42830",
                format!("{target} is not the primary key of {parent}"),
            ));
        }
    } else if let Some(target) = target
        && !names.contains(&target)
    {
        return Err(Error::column(&target));
    }
    let base = format!("{table}_{}_fkey", names[column]);
    let name = name.or(f.name.as_ref()).map(syntax::ident);
    extras.foreign.push(Foreign {
        name: name.unwrap_or_else(|| choose(extras, base)),
        column,
        table: parent,
        cascade,
    });
    Ok(())
}
fn make_column(
    db: &Database,
    table: &str,
    def: &ast::ColumnDef,
    names: &[String],
    index: usize,
    role: Role,
    mut extras: Extras,
) -> Result<Definition> {
    let declared = def.data_type.to_string();
    let serial = match declared.to_ascii_uppercase().as_str() {
        "SERIAL" | "SERIAL4" | "SMALLSERIAL" | "SERIAL2" => Some(Kind::I32),
        "BIGSERIAL" | "SERIAL8" => Some(Kind::I64),
        _ => None,
    };
    let kind = match serial {
        Some(kind) => kind,
        None => Kind::from_name(&declared)?,
    };
    let mut c = Column::new(syntax::ident(&def.name), kind, role);
    if serial.is_some() {
        c.nullable = false;
        c.default = Some(Fill::Identity { always: false });
    }
    let mut key = false;
    for o in &def.options {
        match &o.option {
            ColumnOption::NotNull => c.nullable = false,
            ColumnOption::Null => c.nullable = true,
            ColumnOption::PrimaryKey(_) => {
                key = true;
                c.nullable = false;
                if let Some(name) = &o.name {
                    extras.key_name = Some(syntax::ident(name));
                }
            }
            ColumnOption::Generated {
                generation_expr: Some(e),
                generation_expr_mode: Some(ast::GeneratedExpressionMode::Stored),
                ..
            } => c.generated = Some(projection(e, names, kind)?),
            ColumnOption::Generated {
                generated_as: mode @ (ast::GeneratedAs::Always | ast::GeneratedAs::ByDefault),
                sequence_options,
                generation_expr: None,
                ..
            } if c.default.is_none() => {
                if sequence_options.as_ref().is_some_and(|o| !o.is_empty()) {
                    return Err(Error::unsupported("options of an identity column"));
                }
                c.nullable = false;
                c.default = Some(Fill::Identity {
                    always: matches!(mode, ast::GeneratedAs::Always),
                });
            }
            ColumnOption::Default(e) if c.default.is_none() => c.default = fill(e, kind)?,
            ColumnOption::Check(check) => {
                let base = format!("{table}_{}_check", c.name);
                add_check(&mut extras, o.name.as_ref(), base, check)?
            }
            ColumnOption::ForeignKey(f) => {
                add_foreign(db, &mut extras, (table, names), index, o.name.as_ref(), f)?
            }
            other => {
                return Err(Error::unsupported(format!(
                    "unsupported column constraint {other}"
                )));
            }
        }
    }
    Ok(Definition {
        column: c,
        key,
        extras,
    })
}
fn position(names: &[String], column: &ast::IndexColumn) -> Result<usize> {
    let col = syntax::column(&column.column.expr)
        .filter(|_| column.operator_class.is_none())
        .ok_or_else(|| Error::unsupported("expected a column"))?;
    names
        .iter()
        .position(|n| *n == col)
        .ok_or_else(|| Error::column(&col))
}
/// Add a constraint other than a primary key.
fn constrain(
    db: &Database,
    table: &str,
    names: &[String],
    extras: &mut Extras,
    constraint: &TableConstraint,
) -> Result<()> {
    match constraint {
        TableConstraint::Check(c) => {
            add_check(extras, None, format!("{table}_check"), c)?;
        }
        TableConstraint::ForeignKey(f) => {
            let [column] = &f.columns[..] else {
                return Err(Error::unsupported(
                    "a foreign key must point to a primary key of one column",
                ));
            };
            let column = syntax::ident(column);
            let i = names
                .iter()
                .position(|n| *n == column)
                .ok_or_else(|| Error::column(&column))?;
            add_foreign(db, extras, (table, names), i, None, f)?;
        }
        _ => {
            return Err(Error::unsupported(
                "only PRIMARY KEY, FOREIGN KEY and CHECK constraints are supported",
            ));
        }
    }
    Ok(())
}
pub fn create_schema(
    db: &Database,
    def: &ast::CreateTable,
    series: Option<&Series>,
) -> Result<Schema> {
    if def.temporary
        || def.external
        || def.unlogged
        || def.query.is_some()
        || def.or_replace
        || def.like.is_some()
        || def.inherits.is_some()
        || def.partition_by.is_some()
    {
        return Err(Error::unsupported(
            "expected a persistent table with explicit columns",
        ));
    }
    let table = syntax::name(&def.name)?;
    let names = def
        .columns
        .iter()
        .map(|d| syntax::ident(&d.name))
        .collect::<Vec<_>>();
    let mut cols = vec![];
    let mut primary = vec![];
    let mut extras = Extras::default();
    if let Some(s) = series {
        for tag in &s.tags {
            if tag == &s.time || !names.contains(tag) {
                return Err(Error::column(tag));
            }
        }
    }
    for (i, d) in def.columns.iter().enumerate() {
        let role = match series {
            None => Role::Attribute,
            Some(s) if names[i] == s.time => Role::Time,
            Some(s) if s.tags.contains(&names[i]) => Role::Tag,
            _ => Role::Field,
        };
        let made = make_column(db, &table, d, &names, i, role, extras)?;
        extras = made.extras;
        if made.key {
            if !primary.is_empty() {
                return Err(Error::new("42P16", "multiple primary keys"));
            }
            primary.push(i);
        }
        cols.push(made.column);
    }
    for constraint in &def.constraints {
        let TableConstraint::PrimaryKey(pk) = constraint else {
            constrain(db, &table, &names, &mut extras, constraint)?;
            continue;
        };
        if !primary.is_empty() {
            return Err(Error::new("42P16", "multiple primary keys"));
        }
        extras.key_name = pk.name.as_ref().map(syntax::ident);
        for c in &pk.columns {
            primary.push(position(&names, c)?);
        }
    }
    if series.is_some() && !primary.is_empty() {
        return Err(Error::invalid(
            "time-series keys are determined by tags and time",
        ));
    }
    let mut schema = Schema::new(table, series.is_some(), cols, primary)?;
    schema.extras = extras;
    if let Some(series) = series {
        series.merge.apply(&mut schema.extras);
    }
    schema.validate()?;
    Ok(schema)
}

/// The two writers of an active-active pair merge rows independently, so they
/// can neither share a sequence nor guarantee that a referenced row exists.
fn check_mode(state: &State, s: &Schema) -> Result<()> {
    if state.dual.is_some()
        && (!s.extras.foreign.is_empty() || s.columns.iter().any(Column::identity))
    {
        return Err(Error::unsupported(
            "active-active tables cannot have identity columns or foreign keys",
        ));
    }
    Ok(())
}
pub fn create(state: &State, db: &str, schema: Schema) -> Result<Command> {
    let d = state.database(db)?;
    d.check_no_sql_view(&schema.name)?;
    if d.tables.contains_key(&schema.name) {
        return Err(Error::new(
            "42P07",
            format!("table {} already exists", schema.name),
        ));
    }
    check_mode(state, &schema)?;
    Ok(Command::ddl(
        d,
        state.index,
        Change::Schema {
            schema,
            expected: None,
            guard_data: false,
        },
    ))
}
/// Precompute added columns of old rows at the leader. A concurrent write
/// invalidates this snapshot. No reader can observe a partially filled column.
pub fn add_column(state: &State, db: &str, table: &str, column: Column) -> Result<Command> {
    let mut schema = (*state.table(db, table)?.schema).clone();
    schema.columns.push(column);
    change_schema(state, db, schema)
}
/// Replace the schema of a table by one with more columns or other options.
fn change_schema(state: &State, db: &str, mut schema: Schema) -> Result<Command> {
    let d = state.database(db)?;
    let t = d.table(&schema.name)?;
    let added = schema.columns[t.schema.columns.len()..].to_vec();
    if added
        .iter()
        .any(|c| matches!(c.role, Role::Tag | Role::Time))
    {
        return Err(Error::unsupported(
            "changing point identity requires migration",
        ));
    }
    if t.rows != 0 {
        if added.iter().any(Column::identity) {
            return Err(Error::unsupported(
                "cannot add an identity column to a table with rows",
            ));
        }
        if added
            .iter()
            .any(|c| !c.nullable && c.generated.is_none() && c.default.is_none())
        {
            return Err(Error::new(
                "23502",
                "cannot add required column to a populated table",
            ));
        }
    }
    let backfill = added
        .iter()
        .any(|c| c.generated.is_some() || c.default.is_some());
    let known = &t.schema.extras.checks;
    let checked = schema.extras.checks.iter().any(|c| !known.contains(c));
    schema.revision += 1;
    schema.validate()?;
    check_mode(state, &schema)?;
    let mut cmd = Command::ddl(
        d,
        state.index,
        Change::Schema {
            schema: schema.clone(),
            expected: Some(t.schema.revision),
            guard_data: backfill || checked || added.iter().any(|c| !c.nullable),
        },
    );
    if backfill && t.rows != 0 {
        let mut fills = vec![];
        for c in &added {
            fills.push(dml::default(c)?);
        }
        let mut rows = vec![];
        let mut size = 0;
        t.visit(&Filter::default(), &t.columns(), |chunk| {
            for mut row in chunk {
                row.extend(fills.iter().cloned());
                schema.complete(&mut row)?;
                let mutation = Mutation {
                    key: schema.key(&row)?,
                    row: Some(row.into()),
                };
                size += mutation.bytes();
                if size > MAX_COMMAND {
                    return Err(Error::limit("filling the new column exceeds one commit"));
                }
                rows.push(mutation);
            }
            Ok(true)
        })?;
        cmd.changes.push(Change::write(&schema, rows));
    }
    cmd.check_size()?;
    Ok(cmd)
}
/// The table with an index of this name.
fn indexed<'a>(d: &'a Database, name: &str) -> Option<&'a Schema> {
    d.tables
        .values()
        .map(|t| &*t.schema)
        .find(|s| s.extras.indexes.iter().any(|i| i.name == name))
}
fn create_index(state: &State, db: &str, i: &ast::CreateIndex) -> Result<Option<Command>> {
    let d = state.database(db)?;
    let s = &d.table(&syntax::name(&i.table_name)?)?.schema;
    if i.unique
        || !matches!(i.using, None | Some(ast::IndexType::BTree))
        || !i.include.is_empty()
        || i.nulls_distinct.is_some()
        || !i.with.is_empty()
        || !i.index_options.is_empty()
        || !i.alter_options.is_empty()
    {
        return Err(Error::unsupported(
            "only plain B-tree indexes are supported, without UNIQUE and options",
        ));
    }
    if s.series {
        return Err(Error::unsupported(
            "time-series tables are always indexed by time and tags",
        ));
    }
    let names = s.columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>();
    let mut columns = vec![];
    for c in &i.columns {
        let descending = match &c.column.options.sort {
            None | Some(ast::OrderBySort::Asc) => false,
            Some(ast::OrderBySort::Desc) => true,
            _ => return Err(Error::unsupported("unsupported index order")),
        };
        columns.push(IndexColumn {
            column: position(&names, c)?,
            descending,
        });
    }
    let name = match &i.name {
        Some(name) => syntax::name(name)?,
        None => {
            let parts = columns.iter().map(|c| names[c.column].as_str());
            let base = [&*s.name]
                .into_iter()
                .chain(parts)
                .chain(["idx"])
                .collect::<Vec<_>>()
                .join("_");
            choose(&s.extras, base)
        }
    };
    if i.if_not_exists && indexed(d, &name).is_some() {
        return Ok(None);
    }
    let mut schema = (**s).clone();
    schema.extras.indexes.push(Index {
        name,
        columns,
        filter: i.predicate.as_ref().map(ToString::to_string),
    });
    change_schema(state, db, schema).map(Some)
}
fn drop_index(state: &State, db: &str, name: &str) -> Result<Command> {
    let s = indexed(state.database(db)?, name)
        .ok_or_else(|| Error::new("42704", format!("index {name} does not exist")))?;
    let mut schema = s.clone();
    schema.extras.indexes.retain(|i| i.name != name);
    change_schema(state, db, schema)
}
fn alter(state: &State, db: &str, a: &ast::AlterTable) -> Result<Option<Command>> {
    let table = syntax::name(&a.name)?;
    let d = state.database(db)?;
    let old = &d.table(&table)?.schema;
    let role = if old.series {
        Role::Field
    } else {
        Role::Attribute
    };
    let mut schema = (**old).clone();
    for op in &a.operations {
        let names = schema
            .columns
            .iter()
            .map(|c| c.name.clone())
            .collect::<Vec<_>>();
        match op {
            AlterTableOperation::AddColumn {
                column_def,
                if_not_exists,
                column_position: None,
                ..
            } => {
                let name = syntax::ident(&column_def.name);
                if *if_not_exists && names.contains(&name) {
                    continue;
                }
                let extras = std::mem::take(&mut schema.extras);
                let i = names.len();
                let names = [names, vec![name]].concat();
                let made = make_column(d, &table, column_def, &names, i, role, extras)?;
                if made.key {
                    return Err(Error::unsupported("key migration required"));
                }
                schema.columns.push(made.column);
                schema.extras = made.extras;
            }
            AlterTableOperation::AddConstraint {
                constraint,
                not_valid: false,
            } => constrain(d, &table, &names, &mut schema.extras, constraint)?,
            AlterTableOperation::DropConstraint {
                if_exists, name, ..
            } => {
                let name = syntax::ident(name);
                let e = &mut schema.extras;
                if e.key_name.as_ref() == Some(&name)
                    || e.key_name.is_none() && name == format!("{table}_pkey")
                {
                    return Err(Error::unsupported("a primary key cannot be removed"));
                }
                let before = e.checks.len() + e.foreign.len();
                e.checks.retain(|c| c.name != name);
                e.foreign.retain(|f| f.name != name);
                if e.checks.len() + e.foreign.len() == before && !if_exists {
                    return Err(Error::new(
                        "42704",
                        format!("constraint {name} does not exist"),
                    ));
                }
            }
            AlterTableOperation::SetOptionsParens { options } => {
                if !old.series {
                    return Err(Error::unsupported(
                        "merge_period and merge_after need a time series",
                    ));
                }
                syntax::merge_options(options)?.apply(&mut schema.extras);
            }
            _ => {
                return Err(Error::unsupported(
                    "ALTER TABLE supports ADD COLUMN, ADD CONSTRAINT, DROP CONSTRAINT and SET (merge_period, merge_after)",
                ));
            }
        }
    }
    if schema == **old {
        return Ok(None);
    }
    change_schema(state, db, schema).map(Some)
}
pub fn create_view(state: &State, db: &str, v: View) -> Result<Command> {
    let d = state.database(db)?;
    let t = d.table(&v.table)?;
    d.check_view(&v)?;
    d.check_view_name(&v)?;
    v.check_names(&t.schema)?;
    let tags = v.tags.iter().map(|m| m.idx).collect::<Vec<_>>();
    if !tags.is_empty() && !t.schema.series {
        t.visit(&Filter::default(), &tags, |rows| {
            if rows
                .iter()
                .flatten()
                .any(|v| v.text().is_none_or(str::is_empty))
            {
                return Err(Error::invalid("empty tags in source table"));
            }
            Ok(true)
        })?;
    }
    Ok(Command::ddl(d, state.index, Change::CreateView(v)))
}
pub fn drop_view(state: &State, db: &str, name: &str) -> Result<Command> {
    let d = state.database(db)?;
    let (v, _) = d.view(name)?;
    if !v.read_only {
        return Err(Error::unsupported(
            "drop the native time-series table instead",
        ));
    }
    Ok(Command::ddl(
        d,
        state.index,
        Change::DropView {
            name: v.name.clone(),
            id: v.id.clone(),
            revision: v.revision,
        },
    ))
}
/// Existing points have no value for a new tag, so their identity is unchanged.
pub fn add_tag(state: &State, db: &str, table: &str, tag: &str) -> Result<Command> {
    let d = state.database(db)?;
    let t = d.table(table)?;
    if !t.schema.series {
        return Err(Error::invalid("only time-series tables have tags"));
    }
    if t.schema.columns.iter().any(|c| c.name == tag) {
        return Err(Error::new("42701", format!("column {tag} already exists")));
    }
    let mut schema = (*t.schema).clone();
    schema.columns.push(Column::new(tag, Kind::Text, Role::Tag));
    let time = schema.primary.pop();
    schema.primary.push(schema.columns.len() - 1);
    schema.primary.extend(time);
    schema.revision += 1;
    schema.validate()?;
    Ok(Command::ddl(
        d,
        state.index,
        Change::Schema {
            schema,
            expected: Some(t.schema.revision),
            guard_data: false,
        },
    ))
}
pub async fn create_influx(
    state: &State,
    db: &str,
    name: &str,
    input: &syntax::Influx,
) -> Result<Command> {
    let d = state.database(db)?;
    crate::schema::validate_name(name)?;
    state.check_influx_name(db, name)?;
    let named = |target| Change::CreateInflux(InfluxName::new(name.to_owned(), target));
    match input {
        syntax::Influx::Database(target) => {
            if target != db {
                return Err(Error::invalid(format!(
                    "connect to database {target} to give it another Influx name"
                )));
            }
            Ok(Command::ddl(d, state.index, named(Target::Database)))
        }
        syntax::Influx::Table(table, tags) => {
            let change = named(Target::Table(table.clone()));
            let Some(t) = d.tables.get(table) else {
                let mut cmd = create(state, db, names::layout(table, tags)?)?;
                cmd.changes.push(change);
                return Ok(cmd);
            };
            names::check_layout(&t.schema)?;
            for tag in tags {
                if t.schema.columns[t.schema.idx(tag)?].role != Role::Tag {
                    return Err(Error::invalid(format!("{tag} is not a tag of {table}")));
                }
            }
            Ok(Command::ddl(d, state.index, change))
        }
        syntax::Influx::Query(sql) => {
            let stored = super::query::inspect(d, sql).await?;
            Ok(Command::ddl(d, state.index, named(Target::Query(stored))))
        }
    }
}
pub async fn create_sql_view(state: &State, db: &str, input: &syntax::NewView) -> Result<Command> {
    let d = state.database(db)?;
    let old = d.sql_views.get(&input.name);
    if old.is_some() && !input.replace {
        d.check_no_sql_view(&input.name)?;
    }
    let mut view = super::views::define(d, input).await?;
    if let Some(old) = old {
        d.check_replacement(old, &view)?;
        view.id = old.id.clone();
        view.revision = old.revision + 1;
    }
    Ok(Command::ddl(
        d,
        state.index,
        Change::CreateSqlView {
            view,
            expected: old.map(|o| o.revision),
        },
    ))
}
fn drop_sql_view(state: &State, db: &str, name: &str) -> Result<Command> {
    let d = state.database(db)?;
    let Some(v) = d.sql_views.get(name) else {
        return Err(
            if d.tables.contains_key(name) || d.external.contains_key(name) {
                Error::new("42809", format!("{name} is not a view, use DROP TABLE"))
            } else if d.views.contains_key(name) {
                Error::new(
                    "42809",
                    format!("{name} is a measurement, use DROP MEASUREMENT"),
                )
            } else {
                Error::missing(name)
            },
        );
    };
    Ok(Command::ddl(
        d,
        state.index,
        Change::DropSqlView {
            name: v.name.clone(),
            id: v.id.clone(),
            revision: v.revision,
        },
    ))
}
/// The error with which IF EXISTS does nothing.
fn missing<T>(found: &Result<T>) -> bool {
    found.as_ref().is_err_and(|e| e.code == "42P01")
}
pub fn drop_influx(state: &State, db: &str, name: &str) -> Result<Command> {
    let d = state.database(db)?;
    let n = d.influx.get(name).ok_or_else(|| Error::missing(name))?;
    Ok(Command::ddl(
        d,
        state.index,
        Change::DropInflux {
            name: n.name.clone(),
            id: n.id.clone(),
        },
    ))
}
pub fn drop_table(state: &State, db: &str, name: &str) -> Result<Command> {
    let d = state.database(db)?;
    if let Some(t) = d.external.get(name) {
        return Ok(Command::ddl(
            d,
            state.index,
            Change::DropExternal {
                name: name.to_owned(),
                id: t.schema.id.clone(),
                revision: t.schema.revision,
            },
        ));
    }
    let s = &d.table(name)?.schema;
    Ok(Command::ddl(
        d,
        state.index,
        Change::DropTable {
            name: s.name.clone(),
            id: s.id.clone(),
            revision: s.revision,
        },
    ))
}
/// Also remove the foreign keys that point to the table.
fn drop_cascade(state: &State, db: &str, name: &str) -> Result<Command> {
    let mut cmd = drop_table(state, db, name)?;
    for t in state.database(db)?.referencing(name) {
        let mut schema = (*t.schema).clone();
        schema.extras.foreign.retain(|f| f.table != name);
        schema.revision += 1;
        cmd.changes.insert(
            0,
            Change::Schema {
                schema,
                expected: Some(t.schema.revision),
                guard_data: false,
            },
        );
    }
    Ok(cmd)
}
/// Take every table and measurement along. The catalog revision guards against
/// objects created since the snapshot was read.
pub fn drop_database(state: &State, name: &str) -> Result<Command> {
    let d = state.database(name)?;
    if crate::archive::mounted(d).is_some() {
        return Err(Error::new("55006", "database has a mounted archive"));
    }
    Ok(Command::ddl(d, state.index, Change::DropDatabase))
}
pub fn prepare(state: &State, db: &str, sql: &Sql) -> Result<(Output, Option<Command>)> {
    let (tag, cmd) = match sql {
        Sql::CreateView(input) => {
            let s = &state.table(db, &input.table)?.schema;
            let lookup = match &input.join {
                Some(j) => Some(&state.table(db, &j.table)?.schema),
                None => None,
            };
            // The table of a column and its index. A plain name must be unique.
            let find = |c: &syntax::Name| -> Result<(bool, usize)> {
                let within = |t: &Schema| {
                    c.table
                        .as_ref()
                        .is_none_or(|n| *n == t.name)
                        .then(|| t.idx(&c.column).ok())
                        .flatten()
                };
                match (within(s), lookup.and_then(|t| within(t))) {
                    (Some(_), Some(_)) => Err(Error::new(
                        "42702",
                        format!("column reference {} is ambiguous", c.column),
                    )),
                    (Some(i), None) => Ok((false, i)),
                    (None, Some(i)) => Ok((true, i)),
                    (None, None) => Err(Error::column(&c.to_string())),
                }
            };
            let (mut tags, mut fields, mut extra) = (vec![], vec![], vec![]);
            for (c, alias) in &input.tags {
                let (joined, idx) = find(c)?;
                let list = if joined { &mut extra } else { &mut tags };
                list.push(Mapping {
                    idx,
                    alias: alias.clone(),
                });
            }
            for (c, alias) in &input.fields {
                let (joined, idx) = find(c)?;
                if joined {
                    return Err(Error::unsupported(
                        "lookup columns can only be tags, not fields",
                    ));
                }
                fields.push(Mapping {
                    idx,
                    alias: alias.clone(),
                });
            }
            let join = match &input.join {
                Some(j) => Some(Join {
                    table: j.table.clone(),
                    on: j
                        .on
                        .iter()
                        .map(|(a, b)| match (find(a)?, find(b)?) {
                            ((false, a), (true, b)) | ((true, b), (false, a)) => Ok((a, b)),
                            _ => Err(Error::invalid(
                                "each join condition must compare a column of both tables",
                            )),
                        })
                        .collect::<Result<_>>()?,
                    inner: j.inner,
                    tags: extra,
                }),
                None => None,
            };
            let time = match &input.time {
                Some(c) => match find(c)? {
                    (false, i) => i,
                    _ => return Err(Error::invalid("time must come from the source table")),
                },
                None => s
                    .time()
                    .filter(|_| s.series)
                    .ok_or_else(|| Error::syntax("expected TIME for a relational table"))?,
            };
            let view = View {
                id: format!("view-{}", uuid::Uuid::new_v4().simple()),
                revision: 1,
                table: input.table.clone(),
                name: input.name.clone(),
                time,
                tags,
                fields,
                read_only: true,
                join,
            };
            ("CREATE VIEW", create_view(state, db, view)?)
        }
        Sql::DropView(name) => ("DROP VIEW", drop_view(state, db, name)?),
        Sql::CreateGraph(p) => (
            "CREATE PROPERTY GRAPH",
            crate::graph::create_graph(state.database(db)?, state.index, p)?,
        ),
        Sql::DropGraph(name) => (
            "DROP PROPERTY GRAPH",
            crate::graph::drop_graph(state.database(db)?, state.index, name)?,
        ),
        Sql::CreateInflux(..) => return Err(Error::internal("expected create_influx")),
        Sql::CreateSqlView(_) => return Err(Error::internal("expected create_sql_view")),
        Sql::CreateExternal { .. } => {
            return Err(Error::internal("expected external table planning"));
        }
        Sql::DropSqlView { name, if_exists } => {
            let cmd = drop_sql_view(state, db, name);
            if *if_exists && missing(&cmd) {
                return Ok((Output::command("DROP VIEW"), None));
            }
            ("DROP VIEW", cmd?)
        }
        Sql::AddTag(table, tag) => ("ALTER TABLE", add_tag(state, db, table, tag)?),
        Sql::DropInflux(name) => ("DROP INFLUX DATABASE", drop_influx(state, db, name)?),
        Sql::Series(def, series) => {
            if def.if_not_exists && state.table(db, &syntax::name(&def.name)?).is_ok() {
                return Ok((Output::command("CREATE TABLE"), None));
            }
            let schema = create_schema(state.database(db)?, def, Some(series))?;
            ("CREATE TABLE", create(state, db, schema)?)
        }
        Sql::Standard(stmt) => match stmt.as_ref() {
            Statement::CreateDatabase {
                db_name,
                if_not_exists,
                ..
            } => {
                let name = syntax::name(db_name)?;
                if *if_not_exists && state.databases.contains_key(&name) {
                    return Ok((Output::command("CREATE DATABASE"), None));
                }
                (
                    "CREATE DATABASE",
                    Command::new(&name, state.index, vec![Change::CreateDatabase]),
                )
            }
            Statement::CreateTable(def) => {
                if def.if_not_exists && state.table(db, &syntax::name(&def.name)?).is_ok() {
                    return Ok((Output::command("CREATE TABLE"), None));
                }
                let schema = create_schema(state.database(db)?, def, None)?;
                ("CREATE TABLE", create(state, db, schema)?)
            }
            Statement::AlterTable(a) => {
                return Ok((Output::command("ALTER TABLE"), alter(state, db, a)?));
            }
            Statement::CreateIndex(i) => {
                return Ok((Output::command("CREATE INDEX"), create_index(state, db, i)?));
            }
            Statement::Drop {
                object_type: ObjectType::Index,
                names,
                if_exists,
                table: None,
                ..
            } if names.len() == 1 => {
                let name = syntax::name(&names[0])?;
                if *if_exists && indexed(state.database(db)?, &name).is_none() {
                    return Ok((Output::command("DROP INDEX"), None));
                }
                ("DROP INDEX", drop_index(state, db, &name)?)
            }
            Statement::Drop {
                object_type: ObjectType::Table,
                names,
                if_exists,
                cascade,
                ..
            } if names.len() == 1 => {
                let name = syntax::name(&names[0])?;
                if *if_exists && missing(&state.table(db, &name)) {
                    return Ok((Output::command("DROP TABLE"), None));
                }
                let cmd = if *cascade {
                    drop_cascade(state, db, &name)?
                } else {
                    drop_table(state, db, &name)?
                };
                ("DROP TABLE", cmd)
            }
            Statement::Drop {
                object_type: ObjectType::Database,
                names,
                if_exists,
                cascade: false,
                restrict: false,
                ..
            } if names.len() == 1 => {
                let name = syntax::name(&names[0])?;
                if *if_exists && !state.databases.contains_key(&name) {
                    return Ok((Output::command("DROP DATABASE"), None));
                }
                if name == db {
                    return Err(Error::new(
                        "55006",
                        "cannot drop the currently open database",
                    ));
                }
                ("DROP DATABASE", drop_database(state, &name)?)
            }
            _ => return Err(Error::unsupported("unsupported SQL statement")),
        },
    };
    Ok((Output::command(tag), Some(cmd)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn schema_from_manual() {
        let text = include_str!("../../docs/json-sql.md")
            .split("\u{60}\u{60}\u{60}sql\n")
            .nth(1)
            .unwrap()
            .split(';')
            .next()
            .unwrap();
        let sql = syntax::one(text).unwrap();
        let mut state = State::initial("lab");
        let (_, cmd) = prepare(&state, "lab", &sql).unwrap();
        state.apply(&cmd.unwrap(), 1).unwrap();
        let s = &state.table("lab", "telemetry").unwrap().schema;
        assert_eq!(s.primary, [0, 1]);
        assert_eq!(s.columns[3].generated.as_ref().unwrap().source, 2);
        let definition =
            "readings ON telemetry TIME recorded_at TAGS (machine) FIELDS (temp_c AS temperature)";
        let sql = syntax::one(&format!("CREATE MEASUREMENT {definition}")).unwrap();
        // Scripts written for earlier versions keep working.
        let earlier = syntax::one(&format!("CREATE INFLUX VIEW {definition}")).unwrap();
        assert_eq!(format!("{sql:?}"), format!("{earlier:?}"));
        for drop in ["DROP MEASUREMENT readings", "DROP INFLUX VIEW readings"] {
            assert!(
                matches!(syntax::one(drop), Ok(syntax::Sql::DropView(name)) if name == "readings")
            );
        }
        let (_, cmd) = prepare(&state, "lab", &sql).unwrap();
        state.apply(&cmd.unwrap(), 2).unwrap();
        assert_eq!(
            state
                .database("lab")
                .unwrap()
                .view("readings")
                .unwrap()
                .0
                .lookup("temperature")
                .unwrap(),
            3
        );
    }

    /// How finished days are merged is a setting of a time series.
    #[test]
    fn merge_options_of_a_time_series() {
        let mut state = State::initial("lab");
        let run = |state: &mut State, sql: &str| -> Result<bool> {
            let (_, cmd) = prepare(state, "lab", &syntax::one(sql)?)?;
            let changed = cmd.is_some();
            if let Some(cmd) = cmd {
                state.apply(&cmd, state.index + 1)?;
            }
            Ok(changed)
        };
        let series = |name: &str, options: &str| {
            format!(
                "CREATE TIMESERIES TABLE {name} (time TIMESTAMPTZ NOT NULL, v FLOAT8) TIME time {options}"
            )
        };
        let merging = |state: &State, name: &str| {
            let extras = &state.table("lab", name).unwrap().schema.extras;
            (extras.monthly, extras.merge_after_days)
        };
        run(&mut state, &series("a", "")).unwrap();
        assert_eq!(merging(&state, "a"), (false, 0));
        let both = "WITH (merge_period = 'month', merge_after = '7 days')";
        run(&mut state, &series("b", both)).unwrap();
        assert_eq!(merging(&state, "b"), (true, 7));
        // Each option changes alone, and the same value changes nothing.
        for (set, expected, changed) in [
            ("merge_after = '1 day'", (true, 1), true),
            ("merge_period = 'day'", (false, 1), true),
            ("merge_period = 'DAY'", (false, 1), false),
            ("merge_after = '0 days'", (false, 0), true),
        ] {
            let sql = format!("ALTER TABLE b SET ({set})");
            assert_eq!(run(&mut state, &sql).unwrap(), changed, "{set}");
            assert_eq!(merging(&state, "b"), expected, "{set}");
        }
        for wrong in [
            "merge_period = 'week'",
            "merge_after = '7'",
            "merge_after = '-1 days'",
            "merge_after = '3651 days'",
            "fillfactor = 70",
        ] {
            assert!(run(&mut state, &format!("ALTER TABLE b SET ({wrong})")).is_err());
            assert!(run(&mut state, &series("c", &format!("WITH ({wrong})"))).is_err());
        }
        run(&mut state, "CREATE TABLE t (id BIGINT PRIMARY KEY)").unwrap();
        let ordinary = "ALTER TABLE t SET (merge_after = '7 days')";
        assert!(run(&mut state, ordinary).is_err());
        assert_eq!(merging(&state, "b"), (false, 0));
    }
}
