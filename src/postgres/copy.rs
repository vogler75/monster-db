//! PostgreSQL binary COPY. COPY OUT keeps the read state and query slot until
//! the last batch is sent, including time spent waiting on a slow client. COPY
//! IN collects the rows and inserts them with one commit.
use super::{Pg, Prepared, codec, pg};
use crate::{
    columnar,
    engine::MAX_COMMAND,
    error::{Error, Result},
    sql::{
        params, query,
        session::Session,
        syntax::{self, Sql},
    },
    value::Kind,
};
use async_trait::async_trait;
use bytes::{BufMut, BytesMut};
use futures::{Sink, SinkExt, TryStreamExt};
use pgwire::{
    api::{
        ClientInfo, ConnectionHandle, PgWireConnectionState,
        copy::{CopyHandler, send_copy_in_response},
        portal::{Format, Portal},
        results::{CopyResponse, Tag},
    },
    error::{PgWireError, PgWireResult},
    messages::{
        PgWireBackendMessage as Message,
        copy::{CopyData, CopyDone, CopyFail, CopyOutResponse},
    },
};
use sqlparser::ast::{
    self, CopyLegacyOption, CopyOption, CopySource, CopyTarget, SetExpr, Statement,
};
use std::{fmt::Debug, sync::Arc, time::Duration};

const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";

pub(super) fn is_copy(sql: &Sql) -> bool {
    matches!(sql.statement(), Some(Statement::Copy { .. }))
}

pub(super) fn is_copy_in(sql: &Sql) -> bool {
    matches!(sql.statement(), Some(Statement::Copy { to: false, .. }))
}

/// Find mistakes in a COPY statement without its table.
pub(super) fn check(sql: &Sql) -> Result<()> {
    if is_copy_in(sql) {
        insert(sql).map(drop)
    } else {
        source(sql).map(drop)
    }
}

fn check_format(
    options: &[CopyOption],
    legacy: &[CopyLegacyOption],
    values: &[Option<String>],
) -> Result<()> {
    let binary = match (options, legacy) {
        ([CopyOption::Format(format)], []) => format.value.eq_ignore_ascii_case("binary"),
        ([], [CopyLegacyOption::Binary]) => true,
        _ => false,
    };
    if !binary || !values.is_empty() {
        return Err(Error::unsupported(
            "COPY requires FORMAT BINARY with no other options",
        ));
    }
    Ok(())
}

/// The INSERT for `COPY table FROM STDIN`, still without its rows.
fn insert(sql: &Sql) -> Result<ast::Insert> {
    let Some(Statement::Copy {
        source: CopySource::Table {
            table_name,
            columns,
        },
        to: false,
        target: CopyTarget::Stdin,
        options,
        legacy_options,
        values,
    }) = sql.statement()
    else {
        return Err(Error::unsupported("only COPY FROM STDIN is supported"));
    };
    check_format(options, legacy_options, values)?;
    let columns = columns.iter().map(ToString::to_string).collect::<Vec<_>>();
    let columns = match columns.is_empty() {
        true => String::new(),
        false => format!(" ({})", columns.join(", ")),
    };
    let text = format!("INSERT INTO {table_name}{columns} VALUES (NULL)");
    if let Sql::Standard(statement) = syntax::one(&text)?
        && let Statement::Insert(insert) = *statement
    {
        return Ok(insert);
    }
    Err(Error::syntax("expected a table"))
}

fn invalid() -> Error {
    Error::new("22P04", "invalid binary COPY data")
}
fn take<'a>(rest: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (part, tail) = rest.split_at_checked(n).ok_or_else(invalid)?;
    *rest = tail;
    Ok(part)
}
fn number(rest: &mut &[u8]) -> Result<i32> {
    let bytes = take(rest, 4)?.try_into().map_err(|_| invalid())?;
    Ok(i32::from_be_bytes(bytes))
}
fn size(n: i32) -> Result<usize> {
    n.try_into().map_err(|_| invalid())
}

/// `COPY table FROM STDIN` while its rows arrive.
pub(super) struct Incoming {
    text: Arc<str>,
    insert: ast::Insert,
    kinds: Vec<Kind>,
    data: BytesMut,
}
impl Incoming {
    /// The rows as literals of their column types.
    fn rows(&self) -> Result<Vec<Vec<ast::Expr>>> {
        let mut rest = &self.data[..];
        if take(&mut rest, SIGNATURE.len())? != SIGNATURE || number(&mut rest)? != 0 {
            return Err(invalid());
        }
        let extension = size(number(&mut rest)?)?;
        take(&mut rest, extension)?;
        let mut rows = vec![];
        // The trailer is optional, as in PostgreSQL.
        while !rest.is_empty() {
            let count = take(&mut rest, 2)?;
            if count == [0xff, 0xff] {
                break;
            }
            if usize::from(count[0]) << 8 | usize::from(count[1]) != self.kinds.len() {
                return Err(invalid());
            }
            let mut row = Vec::with_capacity(self.kinds.len());
            for &kind in &self.kinds {
                let raw = match number(&mut rest)? {
                    -1 => None,
                    n => Some(take(&mut rest, size(n)?)?),
                };
                let value = codec::parameter(raw, &codec::pg_type(kind), kind, true)?;
                row.push(params::typed(&value, kind)?);
            }
            rows.push(row);
        }
        if !rest.is_empty() {
            return Err(invalid());
        }
        Ok(rows)
    }
}

pub(super) fn source(sql: &Sql) -> Result<Statement> {
    let Some(Statement::Copy {
        source,
        to: true,
        target: CopyTarget::Stdout,
        options,
        legacy_options,
        values,
    }) = sql.statement()
    else {
        return Err(Error::unsupported("only COPY TO STDOUT is supported"));
    };
    check_format(options, legacy_options, values)?;
    match source {
        CopySource::Query(q) => Ok(Statement::Query(q.clone())),
        CopySource::Table {
            table_name,
            columns,
        } => {
            let projection = if columns.is_empty() {
                "*".to_owned()
            } else {
                columns
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let select = syntax::one(&format!("SELECT {projection} FROM {table_name}"))?;
            match select {
                Sql::Standard(s) if matches!(*s, Statement::Query(_)) => Ok(*s),
                _ => Err(Error::syntax("expected a table")),
            }
        }
    }
}

impl Pg {
    // pgwire's default extended handler stops polling cancellation once a
    // response stream is returned. Cover transmission as well as planning.
    pub(super) async fn execute_copy<C>(
        &self,
        client: &mut C,
        portal: &Portal<Prepared>,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<Message> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }
        if !portal.parameters.is_empty() {
            return Err(pg(Error::new("08P01", "COPY does not accept parameters")));
        }
        let stmt = &portal.statement.statement;
        let session = self.session.lock().await;
        if is_copy_in(&stmt.sql) {
            let response = self.copy_in(&session, &stmt.text, &stmt.sql).await?;
            send_copy_in_response(client, response).await?;
            client.set_state(PgWireConnectionState::CopyInProgress(true));
            return Ok(());
        }
        let handle = client
            .session_extensions()
            .get::<Arc<ConnectionHandle>>()
            .ok_or_else(|| pg(Error::internal("missing cancellation handle")))?;
        let cancel = handle.start_query().await;
        client.set_state(PgWireConnectionState::QueryInProgress);
        let result = tokio::select! {
            _ = cancel => Err(PgWireError::QueryCanceled),
            r = self.copy_out(client, &session, &stmt.text, &stmt.sql) => r,
        };
        client.set_state(PgWireConnectionState::ReadyForQuery);
        result
    }

    pub(super) async fn copy_out<C>(
        &self,
        client: &mut C,
        session: &Session,
        text: &str,
        sql: &Sql,
    ) -> PgWireResult<()>
    where
        C: Sink<Message> + Unpin + Send,
        PgWireError: From<C::Error>,
    {
        let running = self.log(session, text, 0);
        let Ok(_slot) = self.slots.try_acquire() else {
            let error = Error::new("53300", "query capacity exhausted");
            running.fail(&error);
            return Err(pg(error));
        };
        let _timer = self.node.monitor.measure();
        let ms = self
            .node
            .store
            .state
            .load()
            .setting(0, "QUERY_TIMEOUT_MS", 30_000);
        let duration = Duration::from_millis(session.effective_timeout(sql, ms));
        let result = tokio::time::timeout(duration, self.send_copy(client, session, sql))
            .await
            .unwrap_or_else(|_| Err(pg(Error::new("57014", "COPY timed out"))));
        match &result {
            Ok(rows) => running.succeed(*rows),
            Err(PgWireError::UserError(info)) => {
                running.fail(&Error::new(&info.code, &info.message))
            }
            Err(_) => running.fail(&Error::new("08006", "COPY connection failed")),
        }
        result.map(|_| ())
    }

    async fn send_copy<C>(
        &self,
        client: &mut C,
        session: &Session,
        sql: &Sql,
    ) -> PgWireResult<usize>
    where
        C: Sink<Message> + Unpin + Send,
        PgWireError: From<C::Error>,
    {
        let statement = source(sql).map_err(pg)?;
        let state = session.snapshot(&self.node).await.map_err(pg)?;
        let db = state.database(&session.db).map_err(pg)?;
        let log = session.viewer(&self.node);
        let (fields, mut stream) = query::copy_stream(db, statement, &session.user, log.as_ref())
            .await
            .map_err(pg)?;
        let width =
            i16::try_from(fields.len()).map_err(|_| pg(Error::limit("too many COPY columns")))?;
        let kinds = fields.iter().map(|f| f.kind).collect::<Vec<_>>();
        let response = CopyOutResponse::new(1, width, vec![1; fields.len()]);
        client.send(Message::CopyOutResponse(response)).await?;

        // One CopyData frame per tuple. PostgreSQL includes the header with
        // the first tuple (or with the trailer for an empty result).
        let mut buf = BytesMut::with_capacity(8192);
        buf.extend_from_slice(SIGNATURE);
        buf.put_u32(0); // flags
        buf.put_u32(0); // extension length
        let mut rows = 0;
        while let Some(batch) = stream
            .try_next()
            .await
            .map_err(query::df_error)
            .map_err(pg)?
        {
            for row in columnar::rows(&batch, &kinds).map_err(pg)? {
                buf.put_i16(width);
                codec::encode_fields(&row, &fields, &Format::UnifiedBinary, &mut buf)
                    .map_err(pg)?;
                client
                    .feed(Message::CopyData(CopyData::new(buf.split().freeze())))
                    .await?;
                rows += 1;
            }
            tokio::task::yield_now().await;
        }
        buf.put_i16(-1);
        client
            .feed(Message::CopyData(CopyData::new(buf.freeze())))
            .await?;
        client.feed(Message::CopyDone(CopyDone::new())).await?;
        client
            .send(Message::CommandComplete(
                Tag::new("COPY").with_rows(rows).into(),
            ))
            .await?;
        Ok(rows)
    }
}

impl Pg {
    /// Start `COPY table FROM STDIN`. The rows follow in messages of their own.
    pub(super) async fn copy_in(
        &self,
        session: &Session,
        text: &str,
        sql: &Sql,
    ) -> PgWireResult<CopyResponse> {
        let open = async {
            let insert = insert(sql)?;
            let state = session.snapshot(&self.node).await?;
            let table = state.table(&session.db, &params::target(&insert.table)?)?;
            let kinds = params::insert_columns(&table.schema, &insert.columns)?
                .into_iter()
                .map(|i| table.schema.columns[i].kind)
                .collect::<Vec<_>>();
            Ok(Incoming {
                text: text.into(),
                insert,
                kinds,
                data: BytesMut::new(),
            })
        };
        let incoming = open
            .await
            .inspect_err(|e| self.log(session, text, 0).fail(e))
            .map_err(pg)?;
        let width = incoming.kinds.len();
        *self.incoming.lock() = Some(incoming);
        Ok(CopyResponse::new(1, width, futures::stream::empty()))
    }

    async fn insert_copied(&self) -> PgWireResult<usize> {
        let incoming = self.incoming.lock().take();
        let incoming = incoming.ok_or_else(|| pg(Error::new("08P01", "no COPY in progress")))?;
        let mut session = self.session.lock().await;
        let rows = incoming
            .rows()
            .inspect_err(|e| self.log(&session, &incoming.text, 0).fail(e))
            .map_err(pg)?;
        let count = rows.len();
        if count == 0 {
            return Ok(0);
        }
        let mut insert = incoming.insert;
        let Some(SetExpr::Values(values)) = insert.source.as_mut().map(|q| q.body.as_mut()) else {
            return Err(pg(Error::internal("invalid COPY")));
        };
        values.rows = rows.into_iter().map(ast::Parens::with_empty_span).collect();
        let sql = Sql::Standard(Box::new(Statement::Insert(insert)));
        self.run(&mut session, &incoming.text, &sql, &[], Format::UnifiedText)
            .await?;
        Ok(count)
    }
}

#[async_trait]
impl CopyHandler for Pg {
    async fn on_copy_data<C>(&self, client: &mut C, message: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<Message> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let result = {
            let mut open = self.incoming.lock();
            match open.as_mut() {
                None => Err(Error::new("08P01", "no COPY in progress")),
                Some(v) if v.data.len() + message.data.len() > MAX_COMMAND => {
                    *open = None;
                    Err(Error::limit("COPY exceeds one commit, send fewer rows"))
                }
                Some(v) => {
                    v.data.extend_from_slice(&message.data);
                    Ok(())
                }
            }
        };
        if result.is_err() {
            self.failed(client).await;
        }
        result.map_err(pg)
    }

    async fn on_copy_done<C>(&self, client: &mut C, _: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<Message> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        match self.insert_copied().await {
            Ok(rows) => {
                let tag = Tag::new("COPY").with_rows(rows);
                client.send(Message::CommandComplete(tag.into())).await?;
                Ok(())
            }
            Err(e) => {
                self.failed(client).await;
                Err(e)
            }
        }
    }

    async fn on_copy_fail<C>(&self, client: &mut C, message: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<Message> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        *self.incoming.lock() = None;
        self.failed(client).await;
        let text = format!("COPY from stdin failed: {}", message.message);
        pg(Error::new("57014", text))
    }
}
