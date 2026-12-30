//! CHECK constraints and cascading deletes. Both are resolved before a commit,
//! so the replicated command has only rows. Foreign keys are tested again when
//! the command is applied, see `Database::check_references`.
use super::{query, syntax};
use crate::{
    engine::{Change, Command, Database, Mutation, State},
    error::{Error, Result},
    schema::{Extras, Key, Schema},
    table::Table,
    value::Row,
};
use sqlparser::ast::Statement;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

async fn violated(db: &Database, s: &Schema) -> Result<()> {
    for c in &s.extras.checks {
        let sql = format!("SELECT 1 FROM placeholder WHERE NOT ({})", c.sql);
        let syntax::Sql::Standard(mut stmt) = syntax::one(&sql)? else {
            return Err(Error::invalid("invalid CHECK expression"));
        };
        if let Statement::Query(q) = stmt.as_mut()
            && let sqlparser::ast::SetExpr::Select(select) = q.body.as_mut()
        {
            select.from = vec![super::dml::relation(s)?];
        }
        let out = query::execute(db, *stmt, 1, false).await?;
        if !out.rows.is_empty() || out.truncated {
            return Err(Error::new(
                "23514",
                format!(
                    "a row of table {} violates check constraint {}",
                    s.name, c.name
                ),
            ));
        }
    }
    Ok(())
}
/// Test the rows of a command that was not prepared as a statement.
pub(crate) async fn check_rows(state: &State, cmd: &Command) -> Result<()> {
    let db = state.database(&cmd.db)?;
    for c in &cmd.changes {
        if let Change::Write { table, rows, .. } = c {
            let rows = rows.iter().filter_map(|m| m.row.as_ref());
            check(db, &db.table(table)?.schema, rows).await?;
        }
    }
    Ok(())
}
/// Test new rows of a table.
pub(crate) async fn check<'a>(
    db: &Database,
    s: &Schema,
    rows: impl Iterator<Item = &'a Arc<Row>>,
) -> Result<()> {
    if s.extras.checks.is_empty() {
        return Ok(());
    }
    let mut plain = s.clone();
    plain.extras = Extras::default();
    let mut t = Table::new(plain);
    for row in rows {
        t.put(&s.key(row)?, Some(row.clone()), 1)?;
    }
    if t.rows == 0 {
        return Ok(());
    }
    let mut db = db.clone();
    db.tables.insert(s.name.clone(), t);
    violated(&db, s).await
}
/// Test the CHECK constraints that a catalog change adds, with all rows of the
/// table. A new constraint also has to be a valid expression.
pub(super) async fn check_catalog(state: &State, cmd: &Command) -> Result<()> {
    for c in &cmd.changes {
        let Change::Schema { schema, .. } = c else {
            continue;
        };
        let known = state.table(&cmd.db, &schema.name).ok();
        let known = known.map_or(&[][..], |t| &t.schema.extras.checks);
        if schema.extras.checks.iter().all(|c| known.contains(c)) {
            continue;
        }
        let mut next = state.clone();
        next.index += 1;
        next.execute(cmd)?;
        violated(next.database(&cmd.db)?, schema).await?;
    }
    Ok(())
}

/// Add the deletions that follow from the deleted rows of a statement.
pub(super) fn cascade(db: &Database, changes: &mut Vec<Change>) -> Result<()> {
    let mut removed = BTreeMap::<String, BTreeSet<Key>>::new();
    let mut queue = VecDeque::new();
    for c in changes.iter() {
        if let Change::Write { table, rows, .. } = c {
            let keys = rows
                .iter()
                .filter(|m| m.row.is_none())
                .map(|m| m.key.clone())
                .collect::<Vec<_>>();
            removed
                .entry(table.clone())
                .or_default()
                .extend(keys.iter().cloned());
            queue.push_back((table.clone(), keys));
        }
    }
    let mut added = BTreeMap::<String, Vec<Mutation>>::new();
    while let Some((table, keys)) = queue.pop_front() {
        for child in db.tables.values() {
            let foreign = child.schema.extras.foreign.iter();
            for f in foreign.filter(|f| f.cascade && f.table == table) {
                let known = removed.entry(child.schema.name.clone()).or_default();
                let mut next = vec![];
                for key in keys.iter().flat_map(|k| child.referrers(f.column, k)) {
                    if known.insert(key.clone()) {
                        next.push(key);
                    }
                }
                if !next.is_empty() {
                    let rows = added.entry(child.schema.name.clone()).or_default();
                    rows.extend(next.iter().map(|key| Mutation {
                        key: key.clone(),
                        row: None,
                    }));
                    queue.push_back((child.schema.name.clone(), next));
                }
            }
        }
    }
    for (table, rows) in added {
        changes.push(Change::write(&db.table(&table)?.schema, rows));
    }
    Ok(())
}
