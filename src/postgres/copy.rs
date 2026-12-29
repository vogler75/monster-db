//! PostgreSQL binary COPY OUT. Keep the read state and query slot until the
//! last batch is sent, including time spent waiting on a slow client.
use super::{Pg, Prepared, codec, pg};
use crate::{
    columnar,
    error::{Error, Result},
    sql::{
        query,
        session::Session,
        syntax::{self, Sql},
    },
};
use bytes::{BufMut, BytesMut};
use futures::{Sink, SinkExt, TryStreamExt};
use pgwire::{
    api::{
        ClientInfo, ConnectionHandle, PgWireConnectionState,
        portal::{Format, Portal},
        results::Tag,
    },
    error::{PgWireError, PgWireResult},
    messages::{
        PgWireBackendMessage as Message,
        copy::{CopyData, CopyDone, CopyOutResponse},
    },
};
use sqlparser::ast::{CopyLegacyOption, CopyOption, CopySource, CopyTarget, Statement};
use std::{sync::Arc, time::Duration};

pub(super) fn is_copy(sql: &Sql) -> bool {
    matches!(sql.statement(), Some(Statement::Copy { .. }))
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
    let binary = match (options.as_slice(), legacy_options.as_slice()) {
        ([CopyOption::Format(format)], []) => format.value.eq_ignore_ascii_case("binary"),
        ([], [CopyLegacyOption::Binary]) => true,
        _ => false,
    };
    if !binary || !values.is_empty() {
        return Err(Error::unsupported(
            "COPY requires FORMAT BINARY with no other options",
        ));
    }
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
        buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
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
