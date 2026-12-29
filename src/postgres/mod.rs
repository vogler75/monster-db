pub mod codec;
mod copy;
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
use futures::{Sink, SinkExt};
use pgwire::{
    api::{
        ClientInfo, ClientPortalStore, ConnectionManager, DEFAULT_NAME, PgWireConnectionState,
        PgWireServerHandlers, PidSecretKeyGenerator, RandomPidSecretKeyGenerator, Type,
        auth::{self as startup, DefaultServerParameterProvider, StartupHandler},
        cancel::{CancelHandler, DefaultCancelHandler},
        portal::{Format, Portal},
        query::{ExtendedQueryHandler, SimpleQueryHandler},
        results::{FieldInfo, Response},
        stmt::{QueryParser, StoredStatement},
        store::{Entry, PortalStore},
    },
    error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_FATAL},
    messages::{
        PgWireBackendMessage, PgWireFrontendMessage,
        extendedquery::{Execute, Parse, ParseComplete},
        response::TransactionStatus,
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
}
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
        if let Some(name) = client.metadata().get("application_name") {
            session.set_application_name(name);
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
        running.finish(&result);
        codec::response(result.map_err(pg)?, format).map_err(pg)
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
            out.push(
                self.run(&mut s, text, &sql, &[], Format::UnifiedText)
                    .await?,
            );
            self.release_statements(client.portal_store(), &sql)?;
        }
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
            copy::source(&sql)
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
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        let result = if let Some(Entry::Value(portal)) = client.portal_store().get_portal(name)
            && copy::is_copy(&portal.statement.statement.sql)
        {
            self.execute_copy(client, &portal).await
        } else {
            self._on_execute(client, message).await
        };
        if result.is_err() {
            self.failed(client).await
        }
        result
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
        let output = self
            .run(
                &mut s,
                &stmt.text,
                &stmt.sql,
                &bindings,
                portal.result_column_format.clone(),
            )
            .await?;
        self.release_statements(client.portal_store(), &stmt.sql)?;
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
