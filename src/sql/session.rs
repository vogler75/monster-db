use super::{
    constraints, ddl, dml, params,
    preferences::Preferences,
    query,
    syntax::{self, Sql},
    types,
};
use crate::{
    auth::Identity,
    engine::{Applied, Change, Command, MAX_COMMAND, MAX_DELETES, Mutation, State},
    error::{Error, Result},
    query_log::{QueryLog, Viewer},
    schema::Key,
    value::{self, Field, Kind, Output, Value},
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
    /// Resolve file metadata before a proposal, never while applying one.
    async fn external(
        &self,
        db: &crate::engine::Database,
        name: &str,
        location: &str,
    ) -> Result<(Arc<crate::external::Definition>, bool)> {
        Ok((db.files.define(name, location).await?, false))
    }
    /// Take consecutive new numbers of an identity column and return the first.
    async fn numbers(&self, _db: &str, _table: &str, _column: usize, _count: i64) -> Result<i64> {
        Err(Error::unsupported(
            "new values of an identity column are not available here",
        ))
    }
    /// Whether a statement without any change must still be recorded.
    fn records(&self) -> bool {
        false
    }
    /// Whether large deletions can have their compact form.
    fn packs(&self) -> bool {
        true
    }
    /// Whether an open outcome can be resolved by reading the state again. It
    /// cannot with two copies, because the second one may be missing.
    fn settles(&self) -> bool {
        false
    }
}
/// Reserve numbers of an identity column. Returns the last one.
pub(crate) async fn reserve(
    backend: &dyn Backend,
    db: &str,
    table: &str,
    column: usize,
    owner: u64,
    count: i64,
) -> Result<i64> {
    let state = backend.read().await?;
    let change = Change::Reserve {
        id: table.to_owned(),
        column,
        owner,
        count,
    };
    let done = backend
        .commit(Command::new(db, state.index, vec![change]))
        .await?;
    done.revision
        .map(|n| n as i64)
        .ok_or_else(|| Error::internal("no reserved numbers"))
}

#[derive(Debug)]
struct Transaction {
    epoch: Option<u64>,
    settings: Preferences,
    state: Arc<State>,
    writes: BTreeMap<String, BTreeMap<Key, Mutation>>,
    /// The smallest new number of each identity column.
    issued: BTreeMap<(String, usize), i64>,
    started: Instant,
    /// The value of `now()`.
    at: i64,
    /// All statements so far, to repeat them after a conflict. None if the
    /// transaction asked for one snapshot or became too large.
    log: Option<Vec<Step>>,
    recorded: usize,
    failed: bool,
    /// Opened for a group of statements that the client ends with Sync.
    implicit: bool,
    readonly: bool,
    /// All statements see one snapshot.
    pinned: bool,
    /// The client has seen data or its number of changed rows.
    seen: bool,
    bytes: usize,
}
impl Transaction {
    /// What remains of a transaction if its running statement is cancelled.
    fn broken(&self) -> Self {
        static EMPTY: std::sync::OnceLock<Arc<State>> = std::sync::OnceLock::new();
        Self {
            epoch: self.epoch,
            settings: self.settings.clone(),
            state: EMPTY.get_or_init(Default::default).clone(),
            writes: BTreeMap::new(),
            issued: BTreeMap::new(),
            started: self.started,
            at: self.at,
            log: None,
            recorded: 0,
            failed: true,
            implicit: self.implicit,
            readonly: self.readonly,
            pinned: self.pinned,
            seen: true,
            bytes: 0,
        }
    }
    /// Make the changes of a statement visible in this transaction only.
    fn stage(&mut self, db: &str, changes: Vec<Change>) -> Result<()> {
        if self.readonly {
            return Err(Error::new("25006", "read-only transaction"));
        }
        let state = Arc::make_mut(&mut self.state);
        let index = state.index;
        let database = state.databases.get_mut(db).ok_or_else(Error::conflict)?;
        for change in &changes {
            let (table, rows) = match change {
                Change::Write { table, rows, .. } => (table, rows),
                Change::Issued { id, column, first } => {
                    let lowest = self.issued.entry((id.clone(), *column)).or_insert(*first);
                    *lowest = (*lowest).min(*first);
                    continue;
                }
                _ => return Err(Error::internal("unexpected change in a transaction")),
            };
            if rows.is_empty() {
                continue;
            }
            let staged = self.writes.entry(table.clone()).or_default();
            let t = database.tables.get_mut(table).ok_or_else(Error::conflict)?;
            let prior = t.prior(rows.iter().map(|r| &r.key))?;
            for r in rows {
                // Deleted keys are packed later and have their own limit.
                let weigh = |m: &Mutation| if m.row.is_some() { m.bytes() } else { 0 };
                self.bytes += weigh(r);
                t.put_with(&prior, &r.key, r.row.clone(), index + 1, None);
                if let Some(old) = staged.insert(r.key.clone(), r.clone()) {
                    self.bytes -= weigh(&old)
                }
                if self.bytes > MAX_COMMAND || staged.len() > MAX_DELETES {
                    return Err(Error::limit("transaction too large"));
                }
            }
        }
        database.check_references(&changes, u64::MAX, 0)
    }
    fn finish(&self, db: &str) -> Result<Command> {
        let mut changes = vec![];
        for ((id, column), first) in &self.issued {
            changes.push(Change::Issued {
                id: id.clone(),
                column: *column,
                first: *first,
            });
        }
        for (table, rows) in &self.writes {
            let schema = &self.state.table(db, table)?.schema;
            changes.push(Change::write(schema, rows.values().cloned().collect()));
        }
        let cmd = Command::new(db, self.state.index, changes);
        cmd.packed()?.check_size()?;
        Ok(cmd)
    }
    /// Remember a statement and what the client learned from it.
    fn record(&mut self, sql: &Sql, bindings: &[(Kind, Value)], out: &Output) {
        self.seen = true;
        let Some(log) = &mut self.log else { return };
        let size = bindings.iter().map(|(_, v)| v.bytes()).sum::<usize>() + 256;
        self.recorded += size;
        if self.recorded > MAX_COMMAND || log.len() >= MAX_REPLAY {
            self.log = None;
            return;
        }
        log.push(Step {
            sql: sql.clone(),
            bindings: bindings.to_vec(),
            seen: Seen::new(out),
        });
    }
}
const MAX_REPLAY: usize = 20_000;
/// Attempts before a conflict reaches the client.
const ATTEMPTS: usize = 10;
#[derive(Debug, Clone)]
struct Step {
    sql: Sql,
    bindings: Vec<(Kind, Value)>,
    seen: Seen,
}
/// The part of a result that a client can act on.
#[derive(Debug, Clone, PartialEq)]
struct Seen {
    tag: String,
    rows: Option<[u8; 32]>,
}
impl Seen {
    fn new(out: &Output) -> Self {
        use sha2::Digest;
        let rows = (!out.fields.is_empty()).then(|| {
            let mut hash = sha2::Sha256::new();
            for v in out.rows.iter().flatten() {
                let text = v.to_string();
                hash.update([v.kind().is_some() as u8]);
                hash.update((text.len() as u64).to_be_bytes());
                hash.update(text);
            }
            hash.finalize().into()
        });
        Self {
            tag: out.tag.clone(),
            rows,
        }
    }
    /// Whether a repeated statement tells the client the same. With `lower`,
    /// an UPDATE or DELETE may find fewer rows than before.
    fn holds(&self, again: &Self, lower: bool) -> bool {
        let count = |s: &Self| -> Option<(String, u64)> {
            let (verb, n) = s.tag.split_once(' ')?;
            matches!(verb, "UPDATE" | "DELETE").then_some((verb.to_owned(), n.parse().ok()?))
        };
        self == again
            || lower
                && self.rows.is_none()
                && again.rows.is_none()
                && matches!((count(self), count(again)), (Some(a), Some(b)) if a.0 == b.0 && b.1 <= a.1)
    }
}
fn unchanged(changes: &[Change]) -> bool {
    changes
        .iter()
        .all(|c| matches!(c, Change::Write { rows, .. } if rows.is_empty()))
}
fn packed(backend: &dyn Backend, cmd: Command) -> Result<Command> {
    if backend.packs() {
        cmd.packed()
    } else {
        Ok(cmd)
    }
}
/// Commit row changes. If a leader change or a timeout leaves the outcome
/// open, submit the same command again and look for its mark. It cannot apply
/// twice, because its own rows are then newer than its snapshot.
async fn commit(backend: &dyn Backend, mut cmd: Command) -> Result<Applied> {
    let rows = cmd
        .changes
        .iter()
        .any(|c| matches!(c, Change::Write { rows, .. } if !rows.is_empty()));
    let settles = rows && backend.settles();
    if settles || backend.packs() && cmd.deletes() {
        cmd = cmd.marked();
    }
    let cmd = packed(backend, cmd)?;
    let Some(mark) = cmd.mark.filter(|_| settles) else {
        return backend.commit(cmd).await;
    };
    let begun = Instant::now();
    let mut open: Option<Error> = None;
    loop {
        let error = match backend.commit(cmd.clone()).await {
            Err(e) if open.is_some() || e.code == "57P03" => e,
            done => return done,
        };
        let conflict = (error.code == "40001").then(|| error.clone());
        let first = open.get_or_insert(error);
        if begun.elapsed() >= SETTLE {
            return Err(first.clone());
        }
        if conflict.is_none() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if let Ok(state) = backend.read().await {
            match (state.outcome(mark, cmd.base), conflict) {
                (Some(Some(done)), _) => return Ok(done),
                // No earlier attempt was applied, and none can be any more.
                (Some(None), Some(conflict)) => return Err(conflict),
                // Never repeat the statements if they may have taken effect.
                (None, Some(_)) => return Err(first.clone()),
                (_, None) => (),
            }
        }
    }
}
const SETTLE: Duration = Duration::from_secs(30);

pub struct Session {
    /// The caller sends results above the row limit with `stream`.
    pub large: bool,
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
    /// Messages for the client that do not change the result.
    pub notices: Vec<&'static str>,
}
impl Session {
    pub fn new(db: &str, user: &str) -> Self {
        Self {
            large: false,
            db: db.into(),
            user: user.into(),
            write: true,
            catalog: true,
            drop_objects: true,
            grants: Vec::new(),
            settings: Preferences::default(),
            tx: None,
            notices: vec![],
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
    /// Whether a statement can share its commit with the ones around it.
    pub fn groups(&self, state: &State, sql: &Sql) -> bool {
        let name = match sql.statement() {
            Some(Statement::Insert(i)) => params::target(&i.table),
            Some(Statement::Update(u)) => params::table(&u.table.relation),
            Some(Statement::Delete(d)) => {
                dml::deleted(d).and_then(|from| params::table(&from.relation))
            }
            _ => return false,
        };
        state.dual.is_none()
            && name
                .and_then(|n| Ok(!state.table(&self.db, &n)?.schema.series))
                .unwrap_or(false)
    }
    pub fn in_group(&self) -> bool {
        self.tx.as_ref().is_some_and(|tx| tx.implicit)
    }
    /// Start the implicit transaction of a statement group.
    pub async fn begin_group(&mut self, backend: &dyn Backend) -> Result<()> {
        if self.tx.is_none() {
            self.simple(backend, "BEGIN").await?;
            if let Some(tx) = &mut self.tx {
                tx.implicit = true;
            }
        }
        Ok(())
    }
    /// Commit a statement group, or discard it if one of its statements failed.
    pub async fn end_group(&mut self, backend: &dyn Backend) -> Result<()> {
        if !self.in_group() {
            return Ok(());
        }
        if self.failed() {
            self.rollback();
            return Ok(());
        }
        self.simple(backend, "COMMIT").await.map(drop)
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
    /// The result of a query in batches.
    pub async fn stream(
        &self,
        backend: &dyn Backend,
        sql: &Sql,
        bindings: &[(Kind, Value)],
    ) -> Result<(Vec<Field>, datafusion::execution::SendableRecordBatchStream)> {
        let state = self.snapshot(backend).await?;
        let db = state.database(&self.db)?;
        let log = self.viewer(backend);
        let statement = sql
            .statement()
            .filter(|_| sql.read_only())
            .ok_or_else(|| Error::internal("only a query has a large result"))?;
        let at = self.tx.as_ref().map_or_else(value::now, |tx| tx.at);
        let run = query::row_stream(db, statement.clone(), bindings, &self.user, log.as_ref());
        types::STARTED.scope(at, run).await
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
        let at = self.tx.as_ref().map_or_else(value::now, |tx| tx.at);
        let run = Box::pin(self.execute_inner(backend, sql, bindings));
        let result = types::STARTED.scope(at, run).await;
        if result.is_err() {
            self.fail()
        }
        result
    }
    /// The transaction reads something that a replay cannot compare.
    pub fn unrepeatable(&mut self) {
        if let Some(tx) = &mut self.tx {
            tx.log = None;
        }
    }
    /// Commit a transaction. After a conflict, run its statements again on the
    /// current state, as PostgreSQL would after waiting for the other writer.
    /// Commit that only if the client has seen nothing else.
    async fn finish(&self, backend: &dyn Backend, mut tx: Transaction) -> Result<u64> {
        let mut attempt = 0;
        let lower = tx.settings.lower_counts;
        loop {
            if tx.writes.is_empty() {
                return Ok(tx.state.index);
            }
            let result = commit(backend, tx.finish(&self.db)?).await;
            let conflict = match result {
                Err(e) if e.code == "40001" && attempt < ATTEMPTS => e,
                other => return Ok(other?.index),
            };
            let Some(log) = tx.log.clone() else {
                return Err(conflict);
            };
            attempt += 1;
            let state = backend.read().await?;
            if state.index <= tx.state.index {
                return Err(conflict);
            }
            tx.state = state;
            tx.writes.clear();
            tx.issued.clear();
            tx.bytes = 0;
            let at = tx.at;
            for step in &log {
                let mut slot = Some(&mut tx);
                let run = self.data(backend, &mut slot, &step.sql, &step.bindings);
                let again = Box::pin(types::STARTED.scope(at, run)).await;
                if !again.is_ok_and(|out| step.seen.holds(&Seen::new(&out), lower)) {
                    return Err(conflict);
                }
            }
        }
    }
    /// Run a query or a change of rows in a transaction or on its own.
    async fn data(
        &self,
        backend: &dyn Backend,
        tx: &mut Option<&mut Transaction>,
        sql: &Sql,
        bindings: &[(Kind, Value)],
    ) -> Result<Output> {
        let mut attempt = 0;
        let mut state = match tx {
            Some(tx) => tx.state.clone(),
            None => backend.read().await?,
        };
        loop {
            let db = state.database(&self.db)?;
            let Some(stmt) = sql.statement().filter(|_| !sql.read_only()) else {
                let limit = state.setting(0, "MAX_QUERY_ROWS", 100_000) as usize;
                let log = self.viewer(backend);
                let user = &self.user;
                let result =
                    query::read_as(db, sql, bindings, limit, false, user, log.as_ref()).await;
                let mut out = match result {
                    // The caller can send large results in parts.
                    Err(e) if self.large && e.code == "54000" => {
                        let mut out = Output::select(vec![], vec![]);
                        out.truncated = true;
                        out
                    }
                    result => result?,
                };
                if out.truncated && !self.large {
                    return Err(Error::limit(
                        "query row limit exceeded, use a smaller LIMIT",
                    ));
                }
                out.read_index = state.index;
                return Ok(out);
            };
            let policy = state.dual.as_ref().map(|j| &j.policy);
            let (mut out, changes) =
                dml::prepare(backend, db, stmt, bindings, tx.is_some(), policy).await?;
            if let Some(tx) = tx {
                // Another reference would make each statement copy the catalog.
                drop(state);
                tx.stage(&self.db, changes)?;
                return Ok(out);
            }
            if unchanged(&changes) && !backend.records() {
                out.read_index = state.index;
                return Ok(out);
            }
            let purge = matches!(&changes[..], [Change::Purge { .. }]);
            match commit(backend, Command::new(&self.db, state.index, changes)).await {
                Err(e) if e.code == "40001" && attempt < ATTEMPTS => {
                    attempt += 1;
                    let next = backend.read().await?;
                    if next.index <= state.index {
                        return Err(e);
                    }
                    state = next;
                }
                done => {
                    let done = done?;
                    if purge {
                        out.tag = format!("DELETE {}", done.affected);
                    }
                    out.read_index = done.index;
                    return Ok(out);
                }
            }
        }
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
                        out.read_index = self.finish(backend, tx).await?;
                    }
                    self.settings = settings;
                }
                return Ok(out);
            }
            Some(Statement::StartTransaction { modes, .. }) => {
                if let Some(tx) = &mut self.tx
                    && tx.implicit
                    && !tx.failed
                {
                    tx.implicit = false;
                    return Ok(Output::command("BEGIN"));
                }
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
                let one_snapshot = modes
                    .iter()
                    .any(|m| m.to_string().contains("REPEATABLE READ"));
                self.tx = Some(Transaction {
                    issued: BTreeMap::new(),
                    at: value::now(),
                    log: (!one_snapshot).then(Vec::new),
                    recorded: 0,
                    epoch: role.map(|(e, _)| e),
                    settings: self.settings.clone(),
                    state,
                    writes: BTreeMap::new(),
                    started: Instant::now(),
                    failed: false,
                    implicit: false,
                    readonly,
                    pinned: one_snapshot,
                    seen: false,
                    bytes: 0,
                });
                return Ok(Output::command("BEGIN"));
            }
            _ => (),
        }
        let state = self.snapshot(backend).await?;
        state.database(&self.db)?;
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
            if self.tx.as_ref().is_none_or(|tx| tx.implicit) && query::locks(sql) {
                return Err(Error::unsupported(
                    "FOR UPDATE and FOR SHARE require a transaction",
                ));
            }
            drop(state);
            return self.run(backend, sql, bindings).await;
        }
        if backend.pair_role().is_some_and(|(epoch, write)| {
            !write || self.tx.as_ref().is_some_and(|tx| tx.epoch != Some(epoch))
        }) {
            return Err(Error::new(
                "25006",
                "read-only pair member or changed epoch",
            ));
        }
        if matches!(
            sql.statement(),
            Some(Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_))
        ) {
            if !self.write {
                return Err(Error::forbidden());
            }
            drop(state);
            return self.run(backend, sql, bindings).await;
        }
        if let Some(tx) = &self.tx
            && tx.readonly
        {
            return Err(Error::new("25006", "read-only transaction"));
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
        if self.in_tx() && target.is_some() {
            return Err(Error::new(
                "25001",
                "creating or dropping a database requires autocommit",
            ));
        }
        // A catalog change is always committed at once. It cannot join rows
        // that a later ROLLBACK should still remove.
        let written = self.tx.as_ref().is_some_and(|tx| !tx.writes.is_empty());
        let mut state = if self.in_tx() && !written {
            backend.read().await?
        } else {
            state
        };
        let mut attempt = 0;
        let mut changed = false;
        let out = loop {
            let (mut out, cmd) = self.catalog_change(backend, &state, sql).await?;
            let Some(cmd) = cmd else { break out };
            if written {
                return Err(Error::new(
                    "25001",
                    "DDL cannot follow changed rows in the same transaction",
                ));
            }
            if self.tx.as_ref().is_some_and(|tx| tx.pinned && tx.seen) {
                return Err(Error::new(
                    "25001",
                    "DDL cannot follow queries in a REPEATABLE READ transaction",
                ));
            }
            constraints::check_catalog(&state, &cmd).await?;
            let target = cmd.db.clone();
            let result = backend.commit(cmd).await;
            // Another client may have changed an unrelated table meanwhile.
            if result.as_ref().is_err_and(|e| e.code == "40001") && attempt < ATTEMPTS {
                attempt += 1;
                let next = backend.read().await?;
                if next.index > state.index {
                    state = next;
                    continue;
                }
            }
            // A capture-only planner can validate DDL without applying it.
            if !result.as_ref().is_ok_and(|applied| applied.index == 0) {
                tracing::info!(
                    actor=%self.user, database=%target, operation=%out.tag,
                    resource=?result.as_ref().ok().and_then(|a| a.resource.as_deref()),
                    state=result.as_ref().map_or_else(|e| e.code.as_str(), |_| "APPLIED"),
                    "SQL catalog change"
                );
            }
            out.read_index = result?.index;
            changed = true;
            if self.in_tx() {
                self.notices
                    .push("DDL is committed immediately, ROLLBACK does not undo it");
            }
            break out;
        };
        // After IF NOT EXISTS, the table of another session must be visible.
        let revision = |s: &State| s.databases.get(&self.db).map(|d| d.revision);
        if let Some(tx) = &mut self.tx
            && !written
            && (changed || !tx.pinned && revision(&tx.state) != revision(&state))
        {
            // Earlier reads belong to another snapshot now.
            tx.state = backend.read().await?;
            if let Some(log) = &mut tx.log {
                log.clear();
            }
        }
        Ok(out)
    }
    async fn catalog_change(
        &mut self,
        backend: &dyn Backend,
        state: &State,
        sql: &Sql,
    ) -> Result<(Output, Option<Command>)> {
        if let Sql::CreateExternal { name, location } = sql {
            let db = state.database(&self.db)?;
            db.check_external_name(name)?;
            if crate::archive::mounted(db).is_some_and(|a| a.catalog.schema.name == *name) {
                return Err(Error::new(
                    "42P07",
                    "a mounted archive already uses this name",
                ));
            }
            if let Some(j) = &state.dual
                && j.policy.writer != j.policy.owner
            {
                return Err(Error::new(
                    "25006",
                    format!(
                        "operation requires active-active catalog owner {}",
                        j.policy.owner
                    ),
                ));
            }
            let (definition, warn) = backend.external(db, name, location).await?;
            if warn {
                self.notices.push("External file could not be verified on every peer. Check the external table state on each node.");
            }
            let cmd = Command::ddl(db, state.index, Change::CreateExternal(definition));
            Ok((Output::command("CREATE TABLE"), Some(cmd)))
        } else if let Sql::CreateInflux(name, target) = sql {
            let cmd = ddl::create_influx(state, &self.db, name, target).await?;
            Ok((Output::command("CREATE INFLUX DATABASE"), Some(cmd)))
        } else if let Sql::CreateSqlView(input) = sql {
            let cmd = ddl::create_sql_view(state, &self.db, input).await?;
            Ok((Output::command("CREATE VIEW"), Some(cmd)))
        } else {
            ddl::prepare(state, &self.db, sql)
        }
    }
    async fn run(
        &mut self,
        backend: &dyn Backend,
        sql: &Sql,
        bindings: &[(Kind, Value)],
    ) -> Result<Output> {
        let broken = self.tx.as_ref().map(Transaction::broken);
        let mut tx = std::mem::replace(&mut self.tx, broken);
        let result = self.data(backend, &mut tx.as_mut(), sql, bindings).await;
        if let (Some(tx), Ok(out)) = (&mut tx, &result) {
            tx.record(sql, bindings, out);
        }
        self.tx = tx;
        result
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
                // The parser drops the dot of a name with a prefix.
                let text = stmt.to_string().to_lowercase();
                let text = text.replace("show monsterdb ", "show monsterdb.");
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
