//! SQL changes from the query editor. A statement runs through the same session
//! as a PostgreSQL connection, so roles, checks and audit entries are identical.
use super::{
    App, Error, Identity, J, Result, State, Token, database, int, jobs, receipt, str_field,
};
use crate::{
    engine::{Applied, Command},
    replication::cluster::Replica,
    sql::{
        params,
        session::{Backend, Session},
        syntax::{self, Sql},
    },
    value,
};
use sqlparser::ast::Statement;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// Answer before the GraphQL request limit of 60 seconds.
const MAX_TIME: usize = 50_000;

/// Accept data and catalog changes. Transactions and session settings need a
/// connection that outlives one request.
pub fn check(sql: &Sql) -> Result<()> {
    let returning = match sql.statement() {
        None
        | Some(
            Statement::CreateDatabase { .. }
            | Statement::CreateTable(_)
            | Statement::AlterTable(_)
            | Statement::Drop { .. },
        ) => false,
        Some(Statement::Insert(i)) => i.returning.is_some(),
        Some(Statement::Update(u)) => u.returning.is_some(),
        Some(Statement::Delete(d)) => d.returning.is_some(),
        _ => {
            return Err(Error::unsupported(
                "the editor runs queries, INSERT, UPDATE, DELETE and catalog changes, use a PostgreSQL client for other statements",
            ));
        }
    };
    if returning {
        return Err(Error::unsupported("RETURNING requires a PostgreSQL client"));
    }
    Ok(())
}
/// Use one snapshot for the receipt lookup and the statement, and tag the commit
/// with the request ID.
struct Tagged<'a> {
    node: &'a Replica,
    state: Arc<State>,
    token: Token,
    submitted: AtomicBool,
}
#[async_trait::async_trait]
impl Backend for Tagged<'_> {
    fn query_log(&self) -> Option<&crate::query_log::QueryLog> {
        self.node.query_log()
    }
    async fn read(&self) -> Result<Arc<State>> {
        Ok(self.state.clone())
    }
    async fn external(
        &self,
        db: &crate::engine::Database,
        name: &str,
        location: &str,
    ) -> Result<(Arc<crate::external::Definition>, bool)> {
        self.node.external(db, name, location).await
    }
    async fn commit(&self, mut command: Command) -> Result<Applied> {
        command.token = Some(self.token.clone());
        self.submitted.store(true, Ordering::Release);
        self.node.commit(command).await
    }
    async fn numbers(&self, db: &str, table: &str, column: usize, count: i64) -> Result<i64> {
        self.node.numbers(db, table, column, count).await
    }
    fn packs(&self) -> bool {
        self.node.packs()
    }
    fn records(&self) -> bool {
        true
    }
}
pub async fn execute(app: &App, id: &Identity, input: &J) -> Result<J> {
    if !id.can_write() {
        return Err(Error::forbidden());
    }
    let key = str_field(input, "requestId")?;
    let text = str_field(input, "statement")?;
    if text.len() > 256 << 10 || text.trim().is_empty() {
        return Err(Error::invalid("invalid statement size"));
    }
    let token = statement_token(id, input)?;
    let state = app.node.read().await?;
    let db = database(&state, id, str_field(input, "databaseId")?)?;
    if let Some(result) = state.receipt(&token, value::now()) {
        let result = match result {
            Ok(applied) => app.node.wait_delivery(applied).await,
            other => other,
        };
        return Ok(receipt(key, result));
    }
    let limit = state.setting(0, "QUERY_TIMEOUT_MS", 30_000) as usize;
    let timeout = int(input, "timeoutMs", 10_000)?;
    if timeout == 0 || timeout > limit {
        return Err(Error::limit("query limits exceed capabilities"));
    }
    let sql = syntax::one(text)?;
    if sql.read_only() {
        return Err(Error::invalid("use startQuery for read-only statements"));
    }
    check(&sql)?;
    let bindings = jobs::parameters(input)?;
    if params::infer(&sql, db, &[])?.len() != bindings.len() {
        return Err(Error::new("42P02", "parameter count mismatch"));
    }
    let running = app.node.queries.begin(
        crate::query_log::Origin {
            user: id.id.clone(),
            admin: id.admin(),
            database: db.name.clone(),
            language: "SQL",
            source: "api",
            ..Default::default()
        },
        text,
        bindings.len(),
    );
    let slot = app
        .slots
        .try_acquire()
        .map_err(|_| Error::new("53300", "no query slots available"));
    let _slot = match slot {
        Ok(slot) => slot,
        Err(e) => {
            running.fail(&e);
            return Err(e);
        }
    };
    let _timer = app.node.monitor.measure();
    let mut session = Session::for_identity(&db.name, id);
    let backend = Tagged {
        node: &app.node,
        state: state.clone(),
        token,
        submitted: AtomicBool::new(false),
    };
    let result = tokio::time::timeout(
        Duration::from_millis(timeout.min(MAX_TIME) as u64),
        session.execute(&backend, &sql, &bindings),
    )
    .await;
    let result = match result {
        Ok(result) => result,
        // The log may still accept a submitted commit.
        Err(_) if backend.submitted.load(Ordering::Acquire) => Err(Error::unavailable(
            "statement timed out, check the operation by ID",
        )),
        Err(_) => Err(Error::new(
            "57014",
            "statement timed out, nothing was changed",
        )),
    };
    running.finish(&result);
    result_receipt(key, result)
}

fn result_receipt(key: &str, result: Result<value::Output>) -> Result<J> {
    match result {
        Ok(out) => {
            let mut done = receipt(
                key,
                Ok(Applied {
                    index: out.read_index,
                    ..Default::default()
                }),
            );
            if out.read_index == 0 {
                done["commitIndex"] = J::Null;
            }
            done["commandTag"] = out.tag.into();
            Ok(done)
        }
        Err(e) if matches!(e.code.as_str(), "42501" | "XX000") => Err(e),
        Err(e) => Ok(receipt(key, Err(e))),
    }
}

pub(crate) fn statement_token(id: &Identity, input: &J) -> Result<Token> {
    Token::new(
        &id.id,
        str_field(input, "requestId")?,
        &serde_json::to_vec(&("executeStatement", input)).map_err(Error::internal)?,
    )
}

/// Run the actual SQL binder and mutation planner against an immutable snapshot.
/// This backend has no replica or network and cannot submit the captured command.
struct Preview {
    state: Arc<State>,
    change: std::sync::OnceLock<Command>,
}

#[async_trait::async_trait]
impl Backend for Preview {
    async fn read(&self) -> Result<Arc<State>> {
        Ok(self.state.clone())
    }
    async fn commit(&self, mut cmd: Command) -> Result<Applied> {
        cmd.check_size()?;
        if let Some(j) = &self.state.dual {
            j.validate(&self.state, &cmd, j.policy.writer)?;
        }
        // Even data changes can depend on catalog objects other than the target.
        if !matches!(
            cmd.changes.as_slice(),
            [crate::engine::Change::CreateDatabase]
        ) {
            cmd.catalog = Some(self.state.database(&cmd.db)?.revision);
        }
        // Some constraints (notably view dependencies and sealed ranges) are
        // checked by the state machine. Validate on a private copy without
        // creating a receipt, writing a log entry or contacting a replica.
        // Active-active observations use a separate merge path at delivery.
        if !matches!(cmd.changes.first(), Some(crate::engine::Change::Observe(_))) {
            let mut simulation = (*self.state).clone();
            simulation.index += 1;
            simulation.execute(&cmd)?;
        }
        self.change
            .set(cmd)
            .map_err(|_| Error::invalid("expected one change"))?;
        Ok(Applied::default())
    }
    fn records(&self) -> bool {
        true
    }
}

pub(crate) async fn prepare(
    state: Arc<State>,
    id: &Identity,
    input: &J,
    sql: &Sql,
) -> Result<(String, Option<Command>)> {
    check(sql)?;
    let db = database(&state, id, str_field(input, "databaseId")?)?;
    let bindings = jobs::parameters(input)?;
    if params::infer(sql, db, &[])?.len() != bindings.len() {
        return Err(Error::new("42P02", "parameter count mismatch"));
    }
    let mut session = Session::for_identity(&db.name, id);
    let backend = Preview {
        state,
        change: Default::default(),
    };
    let out = session.execute(&backend, sql, &bindings).await?;
    Ok((out.tag, backend.change.into_inner()))
}

/// Submit exactly the prepared writes. Never evaluate predicates or INSERT SELECT
/// a second time after the client has seen a target and a row count.
pub(crate) async fn submit(
    app: &App,
    id: &Identity,
    input: &J,
    tag: &str,
    command: Option<Command>,
    state: Arc<State>,
    writer_guard: (u64, Option<u64>),
) -> Result<J> {
    let token = statement_token(id, input)?;
    let key = str_field(input, "requestId")?;
    if let Some(result) = state.receipt(&token, value::now()) {
        let result = match result {
            Ok(a) => app.node.wait_delivery(a).await,
            other => other,
        };
        let mut r = receipt(key, result);
        r["replayed"] = serde_json::json!(true);
        return Ok(r);
    }
    let timeout = int(input, "timeoutMs", 10_000)?;
    if timeout == 0
        || timeout > MAX_TIME
        || timeout > state.setting(0, "QUERY_TIMEOUT_MS", 30_000) as usize
    {
        return Err(Error::limit("query limits exceed capabilities"));
    }
    let _slot = app
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::new("53300", "no query slots available"))?;
    let _timer = app.node.monitor.measure();
    let mut out = value::Output::command(tag);
    if let Some(mut cmd) = command {
        cmd.token = Some(token);
        cmd.issued = value::now();
        let applied = match tokio::time::timeout(
            Duration::from_millis(timeout as u64),
            app.node.submit_prepared(cmd, writer_guard),
        )
        .await
        {
            Ok(Ok(applied)) => applied,
            Ok(Err(e)) => return result_receipt(key, Err(e)),
            Err(_) => {
                return Ok(receipt(
                    key,
                    Err(Error::unavailable(
                        "check the operation by ID, submission timed out",
                    )),
                ));
            }
        };
        out.read_index = applied.index;
    }
    result_receipt(key, Ok(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn editor_changes() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "CREATE TABLE t (id INT PRIMARY KEY)",
            "CREATE TIMESERIES TABLE t (at TIMESTAMPTZ, v FLOAT) TIME at",
            "ALTER TABLE t ADD COLUMN b TEXT",
            "DROP TABLE t",
            "DROP MEASUREMENT m",
            "CREATE DATABASE d",
            "DROP DATABASE d",
        ] {
            check(&syntax::one(sql).unwrap()).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for sql in [
            "BEGIN",
            "COMMIT",
            "SET statement_timeout = 1",
            "SHOW TABLES",
            "EXPLAIN DELETE FROM t",
            "DELETE FROM t RETURNING id",
            "INSERT INTO t VALUES (1) RETURNING id",
        ] {
            assert!(check(&syntax::one(sql).unwrap()).is_err(), "{sql}");
        }
    }
}
