pub mod codec;
mod copy;
mod stream;
use crate::{
    auth,
    error::Error,
    query_log::{Origin, Running},
    replication::cluster::Replica,
    sql::{
        session::{Backend, Session},
        syntax::{self, Sql},
    },
    value::{Field, Kind, Value},
};
use async_trait::async_trait;
use codec::pg;
use futures::{Sink, SinkExt, StreamExt};
use pgwire::{
    api::{
        ClientInfo, ClientPortalStore, ConnectionHandle, ConnectionManager, DEFAULT_NAME,
        PgWireConnectionState, PgWireServerHandlers, PidSecretKeyGenerator,
        RandomPidSecretKeyGenerator, Type,
        auth::{self as startup, DefaultServerParameterProvider, StartupHandler},
        cancel::{CancelHandler, DefaultCancelHandler},
        copy::CopyHandler,
        portal::{Format, Portal, PortalExecutionState},
        query::{ExtendedQueryHandler, SimpleQueryHandler, send_query_response},
        results::{FieldInfo, Response, Tag},
        stmt::{QueryParser, StoredStatement},
        store::{Entry, PortalStore},
    },
    error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_FATAL},
    messages::{
        PgWireBackendMessage, PgWireFrontendMessage,
        data::{NoData, ParameterDescription},
        extendedquery::{
            Bind, BindComplete, Close, CloseComplete, Describe, Execute, Flush, Parse,
            ParseComplete, Sync as PgSync, TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
        },
        response::{ReadyForQuery, TransactionStatus},
        simplequery::Query,
        startup::Authentication,
    },
};
use sqlparser::ast::{DiscardObject, Statement};
use std::{collections::BTreeMap, fmt::Debug, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::timeout};

#[derive(Clone, Debug)]
struct Prepared {
    sql: Sql,
    params: Vec<(Type, Kind)>,
    fields: Vec<Field>,
    text: Arc<str>,
}
#[derive(Clone)]
struct Pg {
    peer: std::net::SocketAddr,
    anonymous_read_access: bool,
    /// This peer can log in with an account although the profile has no TLS.
    password_access: bool,
    loopback: bool,
    node: Replica,
    session: Arc<Mutex<Session>>,
    manager: Arc<ConnectionManager>,
    generator: Arc<RandomPidSecretKeyGenerator>,
    slots: Arc<tokio::sync::Semaphore>,
    prepared: Arc<parking_lot::Mutex<BTreeMap<String, usize>>>,
    /// A write that waits for the next message. If that is Sync, the write is
    /// alone and commits by itself. Otherwise it starts a group that commits
    /// as one transaction at Sync, as in PostgreSQL.
    delayed: Arc<parking_lot::Mutex<Option<Delayed>>>,
    /// The rows of a COPY FROM STDIN in progress.
    incoming: Arc<parking_lot::Mutex<Option<copy::Incoming>>>,
}
type Delayed = (Execute, Arc<Portal<Prepared>>);
struct Handlers(Arc<Pg>);
impl PgWireServerHandlers for Handlers {
    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.0.clone()
    }
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.0.clone()
    }
    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.0.clone()
    }
    fn copy_handler(&self) -> Arc<impl CopyHandler> {
        self.0.clone()
    }
    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        Arc::new(DefaultCancelHandler::new(self.0.manager.clone()))
    }
}
fn fatal(e: Error) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        SEVERITY_FATAL.into(),
        e.code,
        e.message,
    )))
}

#[async_trait]
impl StartupHandler for Pg {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let cfg = &self.node.config;
        if !cfg.local() && !client.is_secure() {
            return Err(fatal(Error::new("28000", "TLS required")));
        }
        let password = match message {
            PgWireFrontendMessage::Startup(s) => {
                startup::protocol_negotiation(client, &s).await?;
                startup::save_startup_parameters_to_metadata(client, &s);
                if self.needs_password(client.metadata().get("user").map(String::as_str)) {
                    client.set_state(PgWireConnectionState::AuthenticationInProgress);
                    client
                        .send(PgWireBackendMessage::Authentication(
                            Authentication::CleartextPassword,
                        ))
                        .await?;
                    return Ok(());
                }
                None
            }
            PgWireFrontendMessage::PasswordMessageFamily(v)
                if !cfg.local() || self.password_access =>
            {
                Some(v.into_password()?.password)
            }
            _ => return Err(fatal(Error::new("28000", "invalid startup sequence"))),
        };
        let user = client
            .metadata()
            .get("user")
            .cloned()
            .ok_or_else(|| fatal(Error::new("28000", "user required")))?;
        let db = client
            .metadata()
            .get("database")
            .cloned()
            .unwrap_or_else(|| cfg.database.clone());
        let identity = if let Some(password) = password {
            auth::account(cfg, Some(&user), password.as_bytes()).await
        } else {
            let trusted = auth::login(cfg, Some(&user), &[]).await.map_err(fatal)?;
            if self.anonymous_read_access {
                auth::Identity::anonymous_read_access(cfg)
            } else if self.loopback {
                Ok(trusted)
            } else {
                Err(Error::forbidden())
            }
        }
        .map_err(fatal)?;
        identity.check(&db).map_err(fatal)?;
        let current = self.node.read().await.map_err(fatal)?;
        current.database(&db).map_err(fatal)?;
        let mut session = Session::for_identity(&db, &identity);
        session.large = true;
        if let Some(name) = client.metadata().get("application_name") {
            session.set_application_name(name);
        }
        // Other settings in the startup options have never had an effect.
        if let Some(options) = client.metadata().get("options") {
            for setting in options.split("-c").map(str::trim) {
                let Some((name, value)) = setting.split_once('=') else {
                    continue;
                };
                let Some(own) = name.strip_prefix("monsterdb.") else {
                    continue;
                };
                if !own.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                    return Err(fatal(Error::invalid("invalid startup option")));
                }
                let text = format!("SET {name} = '{}'", value.replace('\'', "''"));
                let sql = syntax::one(&text).map_err(fatal)?;
                session
                    .execute(&self.node, &sql, &[])
                    .await
                    .map_err(fatal)?;
            }
        }
        *self.session.lock().await = session;
        let (pid, secret) = self.generator.generate(client);
        client.set_pid_and_secret_key(pid, secret);
        let (pid, key) = client.pid_and_secret_key();
        let (handle, guard) = self.manager.register(pid, key);
        client.session_extensions().insert(handle);
        client.session_extensions().insert(guard);
        let mut params = DefaultServerParameterProvider::default();
        params.server_version = format!("16.0-MonsterDB-{}", env!("CARGO_PKG_VERSION"));
        params.time_zone = "UTC".into();
        params.is_superuser = identity.cluster_admin();
        params.default_transaction_read_only =
            !identity.can_write() || self.node.allow_write().is_err();
        startup::finish_authentication(client, &params).await
    }
}
impl Pg {
    /// With password access, account names ask for a password. The database name
    /// keeps its passwordless login on loopback, as do anonymous LAN readers.
    fn needs_password(&self, user: Option<&str>) -> bool {
        let cfg = &self.node.config;
        if !cfg.local() || !self.password_access {
            return !cfg.local();
        }
        if self.loopback {
            return user != Some(cfg.database.as_str());
        }
        !self.anonymous_read_access || cfg.accounts.iter().any(|a| Some(a.id.as_str()) == user)
    }
    // Keep the wire transaction status in sync on cancellation and failed
    // COMMIT. pgwire can drop the query future before Session::execute returns.
    async fn failed<C: ClientInfo + Send>(&self, client: &mut C) {
        let mut session = self.session.lock().await;
        session.fail();
        client.set_transaction_status(if session.in_tx() {
            TransactionStatus::Error
        } else {
            TransactionStatus::Idle
        });
    }

    /// Tell the client about effects that differ from PostgreSQL.
    async fn notify<C>(&self, client: &mut C) -> PgWireResult<()>
    where
        C: Sink<PgWireBackendMessage> + Unpin + Send,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let notices = std::mem::take(&mut self.session.lock().await.notices);
        for text in notices {
            let info = ErrorInfo::new("NOTICE".into(), "00000".into(), text.into());
            client
                .feed(PgWireBackendMessage::NoticeResponse(info.into()))
                .await?;
        }
        Ok(())
    }
    /// Execute the waiting write, alone or as the first one of a group.
    async fn proceed<C>(&self, client: &mut C, alone: bool) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some((message, _)) = self.delayed.lock().take() else {
            return Ok(());
        };
        let mut result = Ok(());
        if !alone {
            let begun = self.session.lock().await.begin_group(&self.node).await;
            result = begun.map_err(pg);
        }
        if result.is_ok() {
            result = self._on_execute(client, message).await;
        }
        if result.is_err() {
            self.failed(client).await
        }
        result
    }
    async fn write_in_group<C>(&self, client: &mut C, portal: &Portal<Prepared>) -> PgWireResult<()>
    where
        C: Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let begun = self.session.lock().await.begin_group(&self.node).await;
        begun.map_err(pg)?;
        let tag = match self.execute_portal(portal).await? {
            Response::Query(mut out) => {
                let mut count = 0;
                while let Some(row) = out.data_rows.next().await {
                    client.feed(PgWireBackendMessage::DataRow(row?)).await?;
                    count += 1;
                }
                Tag::new(&out.command_tag).with_rows(count)
            }
            Response::Execution(tag) => tag,
            _ => return Err(pg(Error::internal("unexpected result of a write"))),
        };
        client
            .send(PgWireBackendMessage::CommandComplete(tag.into()))
            .await?;
        Ok(())
    }
    async fn execute_portal(&self, portal: &Portal<Prepared>) -> PgWireResult<Response> {
        let mut s = self.session.lock().await;
        let stmt = &portal.statement.statement;
        if portal.parameters.len() != stmt.params.len() {
            s.fail();
            return Err(pg(Error::new("08P01", "parameter count mismatch")));
        }
        codec::check_count(&portal.parameter_format, stmt.params.len()).map_err(pg)?;
        let bindings = portal
            .parameters
            .iter()
            .zip(&stmt.params)
            .enumerate()
            .map(|(i, (bytes, (t, k)))| {
                let v = codec::parameter(
                    bytes.as_deref(),
                    t,
                    *k,
                    portal.parameter_format.is_binary(i),
                )?;
                Ok((*k, v))
            })
            .collect::<crate::error::Result<Vec<_>>>()
            .inspect_err(|_| s.fail())
            .map_err(pg)?;
        self.run(
            &mut s,
            &stmt.text,
            &stmt.sql,
            &bindings,
            portal.result_column_format.clone(),
        )
        .await
    }
    /// Send a complete result while the query runs. The default handler of
    /// pgwire collects it first, and stops listening for a cancellation.
    async fn execute_read<C>(&self, client: &mut C, portal: &Portal<Prepared>) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }
        let handle = client
            .session_extensions()
            .get::<Arc<ConnectionHandle>>()
            .ok_or_else(|| pg(Error::internal("missing cancellation handle")))?;
        let cancel = handle.start_query().await;
        client.set_state(PgWireConnectionState::QueryInProgress);
        let send = async {
            match self.execute_portal(portal).await? {
                Response::Query(rows) => send_query_response(client, rows, false).await,
                _ => Err(pg(Error::internal("unexpected result of a query"))),
            }
        };
        let result = tokio::select! {
            _ = cancel => Err(PgWireError::QueryCanceled),
            r = send => r,
        };
        client.set_state(PgWireConnectionState::ReadyForQuery);
        *portal.state().lock().await = PortalExecutionState::Finished;
        result
    }
    async fn end_group(&self) -> PgWireResult<()> {
        let mut s = self.session.lock().await;
        if !s.in_group() {
            return Ok(());
        }
        let limit = self.node.store.state.load();
        let ms = limit.setting(0, "QUERY_TIMEOUT_MS", 30_000);
        drop(limit);
        timeout(Duration::from_millis(ms), s.end_group(&self.node))
            .await
            .unwrap_or_else(|_| {
                Err(Error::new(
                    "57014",
                    "commit timed out, its outcome may be unknown",
                ))
            })
            .map_err(pg)
    }
    fn release_statements(&self, store: &impl PortalStore, sql: &Sql) -> PgWireResult<()> {
        let discard = match sql.statement() {
            Some(Statement::Discard {
                object_type: DiscardObject::ALL,
            }) => true,
            Some(Statement::Deallocate { name, .. }) => {
                if name.quote_style.is_some() || !name.value.eq_ignore_ascii_case("ALL") {
                    let name = syntax::ident(name);
                    if store.get_statement(&name).is_none() {
                        return Err(pg(Error::new("26000", "prepared statement does not exist")));
                    }
                    store.rm_statement(&name);
                    self.prepared.lock().remove(&name);
                    return Ok(());
                }
                false
            }
            _ => return Ok(()),
        };
        for name in std::mem::take(&mut *self.prepared.lock()).into_keys() {
            store.rm_statement(&name);
        }
        if discard {
            store.clear_portals()
        }
        Ok(())
    }
    // Record startup and catalog queries only in explicitly opted-in,
    // disposable client compatibility labs. Never log parameter payloads.
    fn trace_test(&self, _sql: &str) {
        #[cfg(feature = "test-controls")]
        if self.node.config.test_controls && std::env::var_os("MDB_TRACE_CLIENT_TEST").is_some() {
            tracing::info!("client-test SQL {}", _sql.replace(['\n', '\r'], " "));
        }
    }
    fn log(&self, s: &Session, text: &str, params: usize) -> Running {
        self.node.queries.begin(
            Origin {
                user: s.user.clone(),
                admin: s.catalog,
                database: s.db.clone(),
                application: s.application_name().to_owned(),
                client: Some(self.peer.to_string()),
                language: "SQL",
                source: "postgres",
                in_transaction: s.in_tx(),
            },
            text,
            params,
        )
    }
    async fn run(
        &self,
        s: &mut Session,
        text: &str,
        sql: &Sql,
        params: &[(Kind, Value)],
        format: Format,
    ) -> PgWireResult<Response> {
        let running = self.log(s, text, params.len());
        let Ok(_slot) = self.slots.try_acquire() else {
            let e = Error::new("53300", "query capacity exhausted");
            running.fail(&e);
            return Err(pg(e));
        };
        let ms = self
            .node
            .store
            .state
            .load()
            .setting(0, "QUERY_TIMEOUT_MS", 30_000);
        let _timer = self.node.monitor.measure();
        let result = timeout(
            Duration::from_millis(s.effective_timeout(sql, ms)),
            s.execute(&self.node, sql, params),
        )
        .await;
        let result = result.unwrap_or_else(|_| {
            s.fail();
            Err(Error::new(
                "57014",
                "statement timed out, submitted commit outcome may be unknown",
            ))
        });
        if result.as_ref().is_ok_and(|out| out.truncated) {
            drop(_slot);
            return self.large(s, sql, params, format, running, ms).await;
        }
        running.finish(&result);
        codec::response(result.map_err(pg)?, format).map_err(pg)
    }
    /// Run a query again whose result is too large to collect.
    async fn large(
        &self,
        s: &mut Session,
        sql: &Sql,
        params: &[(Kind, Value)],
        format: Format,
        running: Running,
        ms: u64,
    ) -> PgWireResult<Response> {
        // Its rows would have to be kept to compare them with a repetition.
        s.unrepeatable();
        let budget = Duration::from_millis(s.effective_timeout(sql, ms));
        let open = timeout(budget, s.stream(&self.node, sql, params))
            .await
            .unwrap_or_else(|_| Err(Error::new("57014", "statement timed out")));
        let (fields, batches) = match open {
            Ok(open) => open,
            Err(e) => {
                running.fail(&e);
                s.fail();
                return Err(pg(e));
            }
        };
        stream::response(stream::Large {
            fields,
            batches,
            format,
            running,
            slots: self.slots.clone(),
            budget,
        })
        .map_err(pg)
    }
}
#[async_trait]
impl SimpleQueryHandler for Pg {
    async fn on_query<C>(&self, client: &mut C, message: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // A client should send Sync first. End its group in any case.
        let delayed = self.delayed.lock().take();
        if let Some((_, portal)) = delayed {
            let result = self.write_in_group(client, &portal).await;
            if result.is_err() {
                self.failed(client).await;
                return result;
            }
        }
        self.end_group().await?;
        let r = self._on_query(client, message).await;
        if r.is_err() {
            self.failed(client).await
        }
        r
    }
    async fn do_query<C>(&self, client: &mut C, text: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut s = self.session.lock().await;
        client.portal_store().rm_statement(DEFAULT_NAME);
        self.trace_test(text);
        let statements = syntax::parse(text)
            .inspect_err(|e| {
                self.log(&s, text, 0).fail(e);
                s.fail()
            })
            .map_err(pg)?;
        if statements.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }
        let single = statements.len() == 1;
        if statements.iter().any(copy::is_copy) {
            if !single {
                return Err(pg(Error::unsupported("send COPY as a separate statement")));
            }
            if copy::is_copy_in(&statements[0]) {
                let response = self.copy_in(&s, text, &statements[0]).await?;
                return Ok(vec![Response::CopyIn(response)]);
            }
            // Keep socket writes inside pgwire's cancellation future.
            self.copy_out(client, &s, text, &statements[0]).await?;
            return Ok(vec![]);
        }
        let mut out = vec![];
        for sql in statements {
            // One message can hold several statements. Log each on its own.
            let part = match sql.statement() {
                Some(s) if !single => Some(s.to_string()),
                _ => None,
            };
            let text = part.as_deref().unwrap_or(text);
            let response = self
                .run(&mut s, text, &sql, &[], Format::UnifiedText)
                .await?;
            match response {
                // As for COPY, a client can also cancel the transmission.
                Response::Query(rows) if single => send_query_response(client, rows, true).await?,
                response => out.push(response),
            }
            self.release_statements(client.portal_store(), &sql)?;
        }
        drop(s);
        self.notify(client).await?;
        Ok(out)
    }
}
#[async_trait]
impl QueryParser for Pg {
    type Statement = Prepared;
    async fn parse_sql<C>(
        &self,
        _: &C,
        text: &str,
        requested: &[Option<Type>],
    ) -> PgWireResult<Option<Prepared>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let mut s = self.session.lock().await;
        self.trace_test(text);
        // Executions are logged later. Planning already finds most mistakes.
        let mut statements = syntax::parse(text)
            .inspect_err(|e| {
                self.log(&s, text, 0).fail(e);
                s.fail()
            })
            .map_err(pg)?;
        if statements.is_empty() {
            return Ok(None);
        }
        if statements.len() != 1 {
            s.fail();
            return Err(pg(Error::syntax("prepared statements require one command")));
        }
        let sql = statements.remove(0);
        if copy::is_copy(&sql) {
            if !requested.is_empty() {
                return Err(pg(Error::unsupported("COPY parameters are not supported")));
            }
            copy::check(&sql)
                .inspect_err(|e| self.log(&s, text, 0).fail(e))
                .map_err(pg)?;
            // COPY describes no result columns. The response carries its own formats.
            return Ok(Some(Prepared {
                sql,
                text: text.into(),
                params: vec![],
                fields: vec![],
            }));
        }
        let types = requested
            .iter()
            .map(|t| t.as_ref().map(codec::kind).transpose().map(Option::flatten))
            .collect::<crate::error::Result<Vec<_>>>()
            .map_err(pg)?;
        let (inferred, fields) = s
            .describe(&self.node, &sql, &types)
            .await
            .inspect_err(|e| {
                self.log(&s, text, types.len()).fail(e);
                s.fail()
            })
            .map_err(pg)?;
        let params = inferred
            .into_iter()
            .enumerate()
            .map(|(i, k)| {
                let ty = requested
                    .get(i)
                    .cloned()
                    .flatten()
                    .filter(|ty| *ty != Type::UNKNOWN)
                    .unwrap_or_else(|| codec::pg_type(k));
                (ty, k)
            })
            .collect();
        Ok(Some(Prepared {
            sql,
            params,
            fields,
            text: text.into(),
        }))
    }
    fn get_parameter_types(&self, s: &Prepared) -> PgWireResult<Vec<Type>> {
        Ok(s.params.iter().map(|(t, _)| t.clone()).collect())
    }
    fn get_result_schema(&self, s: &Prepared, f: Option<&Format>) -> PgWireResult<Vec<FieldInfo>> {
        codec::fields(&s.fields, f.unwrap_or(&Format::UnifiedText)).map_err(pg)
    }
}

/// Statements that change only the session, or the transaction itself.
fn session_only(sql: &Sql) -> bool {
    matches!(
        sql.statement(),
        Some(
            Statement::Set(_)
                | Statement::Reset(_)
                | Statement::ShowVariable { .. }
                | Statement::Discard { .. }
                | Statement::Deallocate { .. }
                | Statement::StartTransaction { .. }
                | Statement::Commit { .. }
                | Statement::Rollback { .. }
        )
    )
}
#[async_trait]
impl ExtendedQueryHandler for Pg {
    type Statement = Prepared;
    type QueryParser = Self;
    fn query_parser(&self) -> Arc<Self> {
        Arc::new(self.clone())
    }
    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.proceed(client, false).await?;
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        let size = name.len().saturating_add(message.query.len());
        let store = client.portal_store();
        if name != DEFAULT_NAME && store.get_statement(name).is_some() {
            self.failed(client).await;
            return Err(pg(Error::new("42P05", "duplicate prepared statement")));
        }
        let exhausted = {
            let mut active = self.prepared.lock();
            if active.len() >= 1024 || active.values().sum::<usize>() + size > 32 << 20 {
                active.retain(|n, _| store.get_statement(n).is_some() && n != DEFAULT_NAME);
            }
            active.len() >= 1024 || active.values().sum::<usize>() + size > 32 << 20
        };
        if exhausted {
            self.failed(client).await;
            return Err(pg(Error::limit("prepared statement budget exceeded")));
        }
        let parsed = match StoredStatement::parse(client, &message, self.query_parser()).await {
            Ok(value) => value,
            Err(error) => {
                self.failed(client).await;
                return Err(error);
            }
        };
        if let Some(stmt) = parsed {
            client.portal_store().put_statement(Arc::new(stmt))
        } else {
            client.portal_store().put_empty_statement(name)
        }
        self.prepared.lock().insert(name.to_string(), size);
        client
            .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
            .await?;
        Ok(())
    }
    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.proceed(client, false).await?;
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        let (mut copy, mut read) = (None, None);
        if let Some(Entry::Value(portal)) = client.portal_store().get_portal(name) {
            let sql = &portal.statement.statement.sql;
            let s = self.session.lock().await;
            let (tx, group) = (s.in_tx(), s.in_group());
            let joins = (!tx || group) && s.groups(&self.node.store.state.load(), sql);
            drop(s);
            if joins && !tx {
                *self.delayed.lock() = Some((message, portal.clone()));
                return Ok(());
            }
            // Time-series rows and DDL commit on their own.
            let alone = matches!(
                sql.statement(),
                Some(Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_))
            ) || !sql.read_only() && !session_only(sql);
            if group && !joins && alone {
                let ended = self.end_group().await;
                if ended.is_err() {
                    self.failed(client).await;
                    return ended;
                }
            }
            if copy::is_copy(sql) {
                copy = Some(portal.clone());
            } else if message.max_rows == 0
                && matches!(sql.statement(), Some(Statement::Query(_)))
                && matches!(*portal.state().lock().await, PortalExecutionState::Initial)
            {
                read = Some(portal.clone());
            }
        }
        let mut result = match (copy, read) {
            (Some(portal), _) => self.execute_copy(client, &portal).await,
            (_, Some(portal)) => self.execute_read(client, &portal).await,
            _ => self._on_execute(client, message).await,
        };
        if result.is_ok() {
            result = self.notify(client).await;
        }
        if result.is_err() {
            self.failed(client).await
        }
        result
    }
    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.proceed(client, false).await?;
        let statement = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        let name = message.portal_name.as_deref().unwrap_or(DEFAULT_NAME);
        let result = match client.portal_store().get_statement(statement) {
            Some(Entry::Value(statement)) => Portal::try_new(&message, statement)
                .map(|portal| client.portal_store().put_portal(Arc::new(portal))),
            Some(Entry::Empty) if message.parameters.is_empty() => {
                client.portal_store().put_empty_portal(name);
                Ok(())
            }
            Some(Entry::Empty) => Err(pg(Error::new("08P01", "parameter count mismatch"))),
            None => Err(PgWireError::StatementNotFound(statement.to_owned())),
        };
        if result.is_err() {
            self.failed(client).await;
            return result;
        }
        client
            .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
            .await?;
        Ok(())
    }
    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.proceed(client, false).await?;
        // pgwire describes a statement with parameters but without a result as
        // one with zero columns. Drivers then expect rows from an INSERT.
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        if message.target_type == TARGET_TYPE_BYTE_STATEMENT
            && let Some(Entry::Value(statement)) = client.portal_store().get_statement(name)
        {
            let described = self.do_describe_statement(client, &statement).await?;
            if described.fields.is_empty() {
                let types = described.parameters.iter().map(Type::oid).collect();
                client
                    .send(PgWireBackendMessage::ParameterDescription(
                        ParameterDescription::new(types),
                    ))
                    .await?;
                client
                    .send(PgWireBackendMessage::NoData(NoData::new()))
                    .await?;
                return Ok(());
            }
        }
        self._on_describe(client, message).await
    }
    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.proceed(client, false).await?;
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => client.portal_store().rm_statement(name),
            TARGET_TYPE_BYTE_PORTAL => client.portal_store().rm_portal(name),
            _ => (),
        }
        client
            .send(PgWireBackendMessage::CloseComplete(CloseComplete::new()))
            .await?;
        Ok(())
    }
    async fn on_flush<C>(&self, client: &mut C, _: Flush) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // The client wants the result of the waiting write before its Sync.
        let delayed = self.delayed.lock().take();
        if let Some((_, portal)) = delayed {
            let result = self.write_in_group(client, &portal).await;
            if result.is_err() {
                self.failed(client).await;
                return result;
            }
        }
        client.flush().await?;
        Ok(())
    }
    async fn on_sync<C>(&self, client: &mut C, _: PgSync) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut result = self.proceed(client, true).await;
        if result.is_ok() {
            result = self.end_group().await;
        }
        // An error here must not make the server wait for another Sync.
        if let Err(e) = result {
            let info: ErrorInfo = e.into();
            client
                .send(PgWireBackendMessage::ErrorResponse(info.into()))
                .await?;
        }
        let status = {
            let mut s = self.session.lock().await;
            if s.in_group() {
                s.rollback();
            }
            match (s.in_tx(), s.failed()) {
                (true, true) => TransactionStatus::Error,
                (true, false) => TransactionStatus::Transaction,
                _ => TransactionStatus::Idle,
            }
        };
        client.set_transaction_status(status);
        client.set_state(PgWireConnectionState::ReadyForQuery);
        client.portal_store().rm_portal(DEFAULT_NAME);
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                status,
            )))
            .await?;
        client.flush().await?;
        Ok(())
    }
    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Prepared>,
        _: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
    {
        let output = self.execute_portal(portal).await?;
        self.release_statements(client.portal_store(), &portal.statement.statement.sql)?;
        Ok(output)
    }
}
pub async fn listen(
    listener: tokio::net::TcpListener,
    node: Replica,
    tls: Option<pgwire::tokio::TlsAcceptor>,
    slots: Arc<tokio::sync::Semaphore>,
) -> std::io::Result<()> {
    let manager = Arc::new(ConnectionManager::new());
    let generator = Arc::new(RandomPidSecretKeyGenerator::default());
    let connections = Arc::new(tokio::sync::Semaphore::new(256));
    loop {
        let (socket, peer) = listener.accept().await?;
        let cfg = &node.config;
        let loopback = peer.ip().is_loopback();
        let local = socket.local_addr().map(|addr| addr.ip()).ok();
        let anonymous_read_access = !loopback
            && cfg.anonymous_read_access.as_ref().is_some_and(|grant| {
                local.is_some_and(|ip| grant.allows_connection(peer.ip(), ip))
            });
        let password_access = cfg.password_access.as_ref().is_some_and(|grant| {
            loopback || local.is_some_and(|ip| grant.allows_connection(peer.ip(), ip))
        });
        // Never let another remote peer reach the passwordless local administrator.
        if cfg.local() && !loopback && !anonymous_read_access && !password_access {
            continue;
        }
        socket.set_nodelay(true)?;
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            continue;
        };
        let handlers = Handlers(Arc::new(Pg {
            peer,
            anonymous_read_access,
            password_access,
            loopback,
            node: node.clone(),
            session: Arc::new(Mutex::new(Session::new(&node.config.database, ""))),
            manager: manager.clone(),
            generator: generator.clone(),
            slots: slots.clone(),
            prepared: Default::default(),
            delayed: Default::default(),
            incoming: Default::default(),
        }));
        let tls = tls.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let session = handlers.0.session.clone();
            let serve = pgwire::tokio::process_socket(socket, tls, handlers);
            tokio::pin!(serve);
            let mut check = tokio::time::interval(Duration::from_secs(10));
            check.tick().await;
            loop {
                tokio::select! {
                    result=&mut serve=>{
                        if let Err(e)=result {tracing::debug!("PostgreSQL connection closed: {e}")}
                        break
                    }
                    _=check.tick()=>{
                        if let Ok(s)=session.try_lock() && (s.user.is_empty() || s.expired()) {
                            tracing::debug!("Closing idle PostgreSQL handshake or expired transaction");
                            break
                        }
                    }
                }
            }
        });
    }
}
