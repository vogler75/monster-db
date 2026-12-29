use super::{
    ddl, dml, params,
    preferences::Preferences,
    query,
    syntax::{self, Sql},
};
use crate::{
    auth::Identity,
    engine::{Applied, Change, Command, MAX_COMMAND, Mutation, State},
    error::{Error, Result},
    query_log::{QueryLog, Viewer},
    schema::Key,
    value::{Field, Kind, Output, Value},
};
use sqlparser::ast::{ObjectType, Statement};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

#[async_trait::async_trait]
pub trait Backend: Send + Sync {
    fn pair_role(&self) -> Option<(u64, bool)> {
        None
    }
    fn query_log(&self) -> Option<&QueryLog> {
        None
    }
    async fn read(&self) -> Result<Arc<State>>;
    async fn commit(&self, command: Command) -> Result<Applied>;
}

#[derive(Debug)]
struct Transaction {
    epoch: Option<u64>,
    settings: Preferences,
    state: Arc<State>,
    writes: BTreeMap<String, BTreeMap<Key, Mutation>>,
    started: Instant,
    failed: bool,
    readonly: bool,
    bytes: usize,
}
impl Transaction {
    fn stage(&mut self, db: &str, change: Change) -> Result<()> {
        if self.readonly {
            return Err(Error::new("25006", "read-only transaction"));
        }
        let Change::Write { table, rows, .. } = change else {
            return Err(Error::unsupported("DDL inside transaction"));
        };
        let staged = self.writes.entry(table.clone()).or_default();
        let state = Arc::make_mut(&mut self.state);
        let t = state
            .databases
            .get_mut(db)
            .and_then(|d| d.tables.get_mut(&table))
            .ok_or_else(Error::conflict)?;
        let prior = t.prior(rows.iter().map(|r| &r.key))?;
        for r in rows {
            self.bytes += r.bytes();
            t.put_with(&prior, &r.key, r.row.clone(), state.index + 1, None);
            if let Some(old) = staged.insert(r.key.clone(), r) {
                self.bytes -= old.bytes()
            }
            if self.bytes > MAX_COMMAND {
                return Err(Error::limit("transaction too large"));
            }
        }
        Ok(())
    }
    fn finish(self, db: &str) -> Result<Command> {
        let mut changes = vec![];
        for (table, rows) in self.writes {
            let schema = &self.state.table(db, &table)?.schema;
            changes.push(Change::write(schema, rows.into_values().collect()));
        }
        let cmd = Command::new(db, self.state.index, changes);
        cmd.check_size()?;
        Ok(cmd)
    }
}

pub struct Session {
    pub db: String,
    pub user: String,
    pub write: bool,
    pub catalog: bool,
    pub drop_objects: bool,
    /// Database names a scoped catalog administrator can create. Empty
    /// grants mean an unrestricted administrator only if catalog is true.
    pub grants: Vec<String>,
    settings: Preferences,
    tx: Option<Transaction>,
}
impl Session {
    pub fn new(db: &str, user: &str) -> Self {
        Self {
            db: db.into(),
            user: user.into(),
            write: true,
            catalog: true,
            drop_objects: true,
            grants: Vec::new(),
            settings: Preferences::default(),
            tx: None,
        }
    }
    /// Apply the role and database grants of an authenticated account.
    pub fn for_identity(db: &str, id: &Identity) -> Self {
        Self {
            write: id.can_write(),
            catalog: id.admin(),
            drop_objects: id.admin(),
            grants: id.databases.clone(),
            ..Self::new(db, &id.id)
        }
    }
    pub(crate) fn viewer<'a>(&'a self, backend: &'a dyn Backend) -> Option<Viewer<'a>> {
        Some(Viewer {
            log: backend.query_log()?,
            user: &self.user,
            admin: self.catalog,
            databases: &self.grants,
        })
    }
    pub fn application_name(&self) -> &str {
        &self.settings().application_name
    }
    pub fn in_tx(&self) -> bool {
        self.tx.is_some()
    }
    fn settings(&self) -> &Preferences {
        self.tx.as_ref().map_or(&self.settings, |t| &t.settings)
    }
    pub fn set_application_name(&mut self, value: &str) {
        self.settings.application_name = value.chars().take(256).collect();
    }
    pub fn effective_timeout(&self, sql: &Sql, cluster_ms: u64) -> u64 {
        if matches!(
            sql.statement(),
            Some(
                Statement::Set(_)
                    | Statement::Reset(_)
                    | Statement::Discard { .. }
                    | Statement::Rollback { .. }
                    | Statement::ShowVariable { .. }
            )
        ) {
            return cluster_ms;
        }
        let session = self.settings().timeout_ms;
        if session == 0 {
            cluster_ms
        } else {
            session.min(cluster_ms)
        }
    }
    pub fn expired(&self) -> bool {
        self.tx
            .as_ref()
            .is_some_and(|t| t.started.elapsed() >= Duration::from_secs(300))
    }
    pub fn failed(&self) -> bool {
        self.tx.as_ref().is_some_and(|t| t.failed)
    }
    pub fn fail(&mut self) {
        if let Some(tx) = &mut self.tx {
            tx.failed = true
        }
    }
    pub fn rollback(&mut self) {
        self.tx = None;
    }
    pub async fn snapshot(&self, backend: &dyn Backend) -> Result<Arc<State>> {
        if let Some(tx) = &self.tx {
            if tx.failed {
                return Err(Error::new(
                    "25P02",
                    "current transaction is aborted, issue ROLLBACK",
                ));
            }
            if tx.started.elapsed() > Duration::from_secs(300) {
                return Err(Error::new("25P03", "transaction expired"));
            }
            Ok(tx.state.clone())
        } else {
            backend.read().await
        }
    }
    pub async fn describe(
        &self,
        backend: &dyn Backend,
        sql: &Sql,
        types: &[Option<Kind>],
    ) -> Result<(Vec<Kind>, Vec<Field>)> {
        if matches!(
            sql.statement(),
            Some(Statement::Rollback { .. } | Statement::Commit { .. })
        ) {
            return Ok((vec![], vec![]));
        }
        let state = self.snapshot(backend).await?;
        let db = state.database(&self.db)?;
        let kinds = params::infer(sql, db, types)?;
        let dummy = kinds.iter().map(|&k| (k, Value::Null)).collect::<Vec<_>>();
        let output = if sql.read_only() {
            query::read_as(db, sql, &dummy, 0, true, &self.user, None).await?
        } else if let Some(stmt) = sql.statement() {
            if let Some(out) = self.utility(stmt, &state, &mut self.settings().clone(), backend)? {
                out
            } else {
                dml::describe(db, stmt).await?
            }
        } else {
            Output::default()
        };
        Ok((kinds, output.fields))
    }
    pub async fn simple(&mut self, backend: &dyn Backend, text: &str) -> Result<Output> {
        let stmt = syntax::one(text).inspect_err(|_| self.fail())?;
        self.execute(backend, &stmt, &[]).await
    }
    pub async fn execute(
        &mut self,
        backend: &dyn Backend,
        sql: &Sql,
        bindings: &[(Kind, Value)],
    ) -> Result<Output> {
        let result = Box::pin(self.execute_inner(backend, sql, bindings)).await;
        if result.is_err() {
            self.fail()
        }
        result
    }
    async fn execute_inner(
        &mut self,
        backend: &dyn Backend,
        sql: &Sql,
        bindings: &[(Kind, Value)],
    ) -> Result<Output> {
        match sql.statement() {
            Some(Statement::Rollback {
                savepoint: None,
                chain: false,
                ..
            }) => {
                self.rollback();
                return Ok(Output::command("ROLLBACK"));
            }
            Some(Statement::Commit { chain: false, .. }) => {
                let mut out = Output::command("COMMIT");
                if let Some(tx) = self.tx.take() {
                    if tx.failed {
                        return Err(Error::new("25P02", "transaction aborted, rolled back"));
                    }
                    if tx.started.elapsed() > Duration::from_secs(300) {
                        return Err(Error::new("25P03", "transaction expired"));
                    }
                    let settings = tx.settings.clone();
                    if !tx.writes.is_empty() {
                        if backend
                            .pair_role()
                            .is_some_and(|(e, w)| !w || Some(e) != tx.epoch)
                        {
                            return Err(Error::new("25006", "writer changed during transaction"));
                        }
                        out.read_index = backend.commit(tx.finish(&self.db)?).await?.index
                    }
                    self.settings = settings;
                }
                return Ok(out);
            }
            Some(Statement::StartTransaction { modes, .. }) => {
                if self.tx.is_some() {
                    return Err(Error::new("25001", "transaction already active"));
                }
                if modes.iter().any(|m| m.to_string().contains("SERIALIZABLE")) {
                    return Err(Error::unsupported(
                        "use REPEATABLE READ for snapshot isolation",
                    ));
                }
                let state = backend.read().await?;
                state.database(&self.db)?;
                let role = backend.pair_role();
                let readonly = role.is_some_and(|(_, w)| !w)
                    || modes.iter().any(|m| m.to_string() == "READ ONLY");
                self.tx = Some(Transaction {
                    epoch: role.map(|(e, _)| e),
                    settings: self.settings.clone(),
                    state,
                    writes: BTreeMap::new(),
                    started: Instant::now(),
                    failed: false,
                    readonly,
                    bytes: 0,
                });
                return Ok(Output::command("BEGIN"));
            }
            _ => (),
        }
        let state = self.snapshot(backend).await?;
        let db = state.database(&self.db)?;
        if let Some(s) = sql.statement() {
            let mut settings = self.settings().clone();
            if let Some(out) = self.utility(s, &state, &mut settings, backend)? {
                if let Some(tx) = &mut self.tx {
                    tx.settings = settings
                } else {
                    self.settings = settings
                }
                return Ok(out);
            }
        }
        if sql.read_only() {
            let limit = state.setting(0, "MAX_QUERY_ROWS", 100_000) as usize;
            let log = self.viewer(backend);
            let mut out =
                query::read_as(db, sql, bindings, limit, false, &self.user, log.as_ref()).await?;
            if out.truncated {
                return Err(Error::limit(
                    "query row limit exceeded, use a smaller LIMIT",
                ));
            }
            out.read_index = state.index;
            return Ok(out);
        }
        if backend.pair_role().is_some_and(|(epoch, write)| {
            !write || self.tx.as_ref().is_some_and(|tx| tx.epoch != Some(epoch))
        }) {
            return Err(Error::new(
                "25006",
                "read-only pair member or changed epoch",
            ));
        }
        if let Some(stmt @ (Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_))) =
            sql.statement()
        {
            if !self.write {
                return Err(Error::forbidden());
            }
            let policy = state.dual.as_ref().map(|j| &j.policy);
            let (mut output, change) =
                dml::prepare(db, stmt, bindings, self.tx.is_some(), policy).await?;
            if let Some(tx) = &mut self.tx {
                tx.stage(&self.db, change)?
            } else {
                let cmd = Command::new(&self.db, state.index, vec![change]);
                output.read_index = backend.commit(cmd).await?.index;
            }
            return Ok(output);
        }
        if self.in_tx() {
            return Err(Error::new("25001", "DDL requires autocommit"));
        }
        if matches!(
            sql,
            Sql::DropView(_) | Sql::DropInflux(_) | Sql::DropSqlView { .. } | Sql::DropGraph(_)
        ) || matches!(sql.statement(), Some(Statement::Drop { .. }))
        {
            if !self.drop_objects {
                return Err(Error::forbidden());
            }
        } else if !self.catalog {
            return Err(Error::forbidden());
        }
        let target = match sql.statement() {
            Some(Statement::CreateDatabase { db_name, .. }) => Some(db_name),
            Some(Statement::Drop {
                object_type: ObjectType::Database,
                names,
                ..
            }) => names.first(),
            _ => None,
        };
        if let Some(name) = target
            && !self.grants.is_empty()
            && !self.grants.contains(&syntax::name(name)?)
        {
            return Err(Error::forbidden());
        }
        let (mut out, cmd) = if let Sql::CreateInflux(name, target) = sql {
            let cmd = ddl::create_influx(&state, &self.db, name, target).await?;
            (Output::command("CREATE INFLUX DATABASE"), Some(cmd))
        } else if let Sql::CreateSqlView(input) = sql {
            let cmd = ddl::create_sql_view(&state, &self.db, input).await?;
            (Output::command("CREATE VIEW"), Some(cmd))
        } else {
            ddl::prepare(&state, &self.db, sql)?
        };
        if let Some(cmd) = cmd {
            let target = cmd.db.clone();
            let result = backend.commit(cmd).await;
            // A capture-only planner can validate DDL without applying it.
            if !result.as_ref().is_ok_and(|applied| applied.index == 0) {
                tracing::info!(
                    actor=%self.user, database=%target, operation=%out.tag,
                    resource=?result.as_ref().ok().and_then(|a| a.resource.as_deref()),
                    state=result.as_ref().map_or_else(|e| e.code.as_str(), |_| "APPLIED"),
                    "SQL catalog change"
                );
            }
            out.read_index = result?.index
        }
        Ok(out)
    }
    fn utility(
        &self,
        stmt: &Statement,
        state: &State,
        settings: &mut Preferences,
        backend: &dyn Backend,
    ) -> Result<Option<Output>> {
        match stmt {
            Statement::Set(change) => {
                settings.set(change)?;
                Ok(Some(Output::command("SET")))
            }
            Statement::Reset(change) => {
                settings.reset(&change.reset)?;
                Ok(Some(Output::command("RESET")))
            }
            Statement::Discard { object_type } => {
                if self.in_tx() {
                    return Err(Error::new("25001", "DISCARD requires autocommit"));
                }
                if matches!(object_type, sqlparser::ast::DiscardObject::ALL) {
                    *settings = Preferences::default();
                }
                Ok(Some(Output::command(format!("DISCARD {object_type}"))))
            }
            Statement::Deallocate { .. } => Ok(Some(Output::command("DEALLOCATE"))),
            Statement::ShowVariable { .. } => {
                let text = stmt.to_string().to_lowercase();
                let name = text.trim_start_matches("show ");
                let passive = backend.pair_role().is_some_and(|(_, w)| !w);
                let val = if name == "in_hot_standby" {
                    if passive { "on" } else { "off" }.to_owned()
                } else {
                    settings.show(
                        name,
                        passive || !self.write || self.tx.as_ref().is_some_and(|tx| tx.readonly),
                        passive || !self.write,
                    )?
                };
                Ok(Some(Output::select(
                    vec![Field::new(name, Kind::Text)],
                    vec![vec![Value::Text(val)]],
                )))
            }
            Statement::ShowTables { .. } => Ok(Some(Output::select(
                vec![Field::new("table_name", Kind::Text)],
                state
                    .database(&self.db)?
                    .tables
                    .keys()
                    .map(|s| vec![Value::Text(s.clone())])
                    .collect(),
            ))),
            _ => Ok(None),
        }
    }
}
