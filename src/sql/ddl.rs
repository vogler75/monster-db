use super::syntax::{self, Series, Sql};
use crate::{
    engine::{Change, Command, MAX_COMMAND, Mutation, State},
    error::{Error, Result},
    influx::names::{self, InfluxName, Target},
    schema::{Column, Join, Mapping, Projection, Role, Schema, View},
    table::Filter,
    value::{Kind, Output},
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
fn make_column(def: &ast::ColumnDef, names: &[String], role: Role) -> Result<(Column, bool)> {
    let kind = Kind::from_name(&def.data_type.to_string())?;
    let mut c = Column::new(syntax::ident(&def.name), kind, role);
    let mut key = false;
    for o in &def.options {
        match &o.option {
            ColumnOption::NotNull => c.nullable = false,
            ColumnOption::Null => c.nullable = true,
            ColumnOption::PrimaryKey(_) => {
                key = true;
                c.nullable = false
            }
            ColumnOption::Generated {
                generation_expr: Some(e),
                generation_expr_mode: Some(ast::GeneratedExpressionMode::Stored),
                ..
            } => c.generated = Some(projection(e, names, kind)?),
            other => {
                return Err(Error::unsupported(format!(
                    "unsupported column constraint {other}"
                )));
            }
        }
    }
    Ok((c, key))
}
pub fn create_schema(def: &ast::CreateTable, series: Option<&Series>) -> Result<Schema> {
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
    let names = def
        .columns
        .iter()
        .map(|d| syntax::ident(&d.name))
        .collect::<Vec<_>>();
    let mut cols = vec![];
    let mut primary = vec![];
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
        let (c, key) = make_column(d, &names, role)?;
        if key {
            if !primary.is_empty() {
                return Err(Error::new("42P16", "multiple primary keys"));
            }
            primary.push(i);
        }
        cols.push(c);
    }
    for constraint in &def.constraints {
        let TableConstraint::PrimaryKey(pk) = constraint else {
            return Err(Error::unsupported(
                "only PRIMARY KEY constraints are supported",
            ));
        };
        if !primary.is_empty() {
            return Err(Error::new("42P16", "multiple primary keys"));
        }
        for c in &pk.columns {
            let col = syntax::column(&c.column.expr)
                .ok_or_else(|| Error::unsupported("expected a primary key column"))?;
            primary.push(
                names
                    .iter()
                    .position(|n| *n == col)
                    .ok_or_else(|| Error::column(&col))?,
            );
        }
    }
    if series.is_some() && !primary.is_empty() {
        return Err(Error::invalid(
            "time-series keys are determined by tags and time",
        ));
    }
    Schema::new(syntax::name(&def.name)?, series.is_some(), cols, primary)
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
/// Precompute an added generated column for old rows at the leader. A concurrent
/// write invalidates this snapshot. No reader can observe a partially filled column.
pub fn add_column(state: &State, db: &str, table: &str, column: Column) -> Result<Command> {
    let d = state.database(db)?;
    let t = d.table(table)?;
    if column.role == Role::Tag || column.role == Role::Time {
        return Err(Error::unsupported(
            "changing point identity requires migration",
        ));
    }
    let backfill = column.generated.is_some();
    if !backfill && !column.nullable && t.rows != 0 {
        return Err(Error::new(
            "23502",
            "cannot add required column to a populated table",
        ));
    }
    let mut schema = (*t.schema).clone();
    schema.columns.push(column);
    schema.revision += 1;
    schema.validate()?;
    let mut cmd = Command::ddl(
        d,
        state.index,
        Change::Schema {
            schema: schema.clone(),
            expected: Some(t.schema.revision),
            guard_data: backfill || !schema.columns.last().unwrap().nullable,
        },
    );
    if backfill && t.rows != 0 {
        let mut rows = vec![];
        let mut size = 0;
        t.visit(&Filter::default(), &t.columns(), |chunk| {
            for mut row in chunk {
                schema.complete(&mut row)?;
                let mutation = Mutation {
                    key: schema.key(&row)?,
                    row: Some(row.into()),
                };
                size += mutation.bytes();
                if size > MAX_COMMAND {
                    return Err(Error::limit("projection backfill exceeds one commit"));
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
        return Err(if d.tables.contains_key(name) {
            Error::new("42809", format!("{name} is not a view, use DROP TABLE"))
        } else if d.views.contains_key(name) {
            Error::new(
                "42809",
                format!("{name} is a measurement, use DROP MEASUREMENT"),
            )
        } else {
            Error::missing(name)
        });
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
        Sql::DropSqlView { name, if_exists } => {
            let cmd = drop_sql_view(state, db, name);
            if *if_exists && missing(&cmd) {
                return Ok((Output::command("DROP VIEW"), None));
            }
            ("DROP VIEW", cmd?)
        }
        Sql::AddTag(table, tag) => ("ALTER TABLE", add_tag(state, db, table, tag)?),
        Sql::DropInflux(name) => ("DROP INFLUX DATABASE", drop_influx(state, db, name)?),
        Sql::Series(create_def, series) => (
            "CREATE TABLE",
            create(state, db, create_schema(create_def, Some(series))?)?,
        ),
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
                (
                    "CREATE TABLE",
                    create(state, db, create_schema(def, None)?)?,
                )
            }
            Statement::AlterTable(a) => {
                let name = syntax::name(&a.name)?;
                let t = state.table(db, &name)?;
                let [
                    AlterTableOperation::AddColumn {
                        column_def,
                        if_not_exists,
                        ..
                    },
                ] = a.operations.as_slice()
                else {
                    return Err(Error::unsupported("expected ALTER TABLE ADD COLUMN"));
                };
                let names = t
                    .schema
                    .columns
                    .iter()
                    .map(|c| c.name.clone())
                    .collect::<Vec<_>>();
                let role = if t.schema.series {
                    Role::Field
                } else {
                    Role::Attribute
                };
                let (column, pk) = make_column(column_def, &names, role)?;
                if pk {
                    return Err(Error::unsupported("key migration required"));
                }
                if *if_not_exists && names.contains(&column.name) {
                    return Ok((Output::command("ALTER TABLE"), None));
                }
                ("ALTER TABLE", add_column(state, db, &name, column)?)
            }
            Statement::Drop {
                object_type: ObjectType::Table,
                names,
                if_exists,
                cascade: false,
                ..
            } if names.len() == 1 => {
                let name = syntax::name(&names[0])?;
                if *if_exists && missing(&state.table(db, &name)) {
                    return Ok((Output::command("DROP TABLE"), None));
                }
                ("DROP TABLE", drop_table(state, db, &name)?)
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
}
