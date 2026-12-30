//! Results above the row limit. They are sent in batches while the query runs,
//! instead of being collected first.
use super::codec::{self, pg};
use crate::{
    columnar,
    error::{Error, Result},
    query_log::Running,
    sql::query,
    value::{Field, Kind, Row},
};
use datafusion::execution::SendableRecordBatchStream;
use futures::{Stream, TryStreamExt, stream};
use pgwire::{
    api::{
        portal::Format,
        results::{QueryResponse, Response},
    },
    error::PgWireResult,
    messages::data::DataRow,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};

/// A transaction does not last longer either.
const LONGEST: Duration = Duration::from_secs(300);

pub(super) struct Large {
    pub fields: Vec<Field>,
    pub batches: SendableRecordBatchStream,
    pub format: Format,
    pub running: Running,
    pub slots: Arc<Semaphore>,
    /// Time for the query itself, without waiting for the client.
    pub budget: Duration,
}

pub(super) fn response(large: Large) -> Result<Response> {
    let header = Arc::new(codec::fields(&large.fields, &large.format)?);
    Ok(Response::Query(QueryResponse::new(header, rows(large))))
}

struct Source {
    batches: SendableRecordBatchStream,
    kinds: Vec<Kind>,
    slots: Arc<Semaphore>,
    left: Duration,
    end: Instant,
    /// The log entry, until the end of the result.
    running: Option<Running>,
    sent: usize,
}
impl Source {
    async fn batch(&mut self) -> Result<Option<Vec<Row>>> {
        let expired = || Error::new("57014", "statement timed out");
        let until = (Instant::now() + self.left).min(self.end);
        // An idle client keeps no query slot.
        let _slot = timeout_at(until, self.slots.acquire())
            .await
            .map_err(|_| Error::new("53300", "query capacity exhausted"))?
            .map_err(Error::internal)?;
        timeout_at(until, self.batches.try_next())
            .await
            .map_err(|_| expired())?
            .map_err(query::df_error)?
            .map(|batch| columnar::rows(&batch, &self.kinds))
            .transpose()
    }
    async fn next(mut self) -> PgWireResult<Option<(Vec<Row>, Self)>> {
        let started = Instant::now();
        let batch = self.batch().await;
        self.left = self.left.saturating_sub(started.elapsed());
        match batch {
            Ok(Some(rows)) => {
                self.sent += rows.len();
                Ok(Some((rows, self)))
            }
            Ok(None) => {
                if let Some(running) = self.running.take() {
                    running.succeed(self.sent);
                }
                Ok(None)
            }
            Err(e) => {
                if let Some(running) = self.running.take() {
                    running.fail(&e);
                }
                Err(pg(e))
            }
        }
    }
}

fn rows(large: Large) -> impl Stream<Item = PgWireResult<DataRow>> {
    let Large {
        fields,
        batches,
        format,
        running,
        slots,
        budget,
    } = large;
    let source = Source {
        batches,
        kinds: fields.iter().map(|f| f.kind).collect(),
        slots,
        left: budget,
        end: Instant::now() + LONGEST,
        running: Some(running),
        sent: 0,
    };
    let fields = Arc::new(fields);
    stream::try_unfold(source, Source::next)
        .map_ok(move |rows| {
            let (fields, format) = (fields.clone(), format.clone());
            stream::iter(
                rows.into_iter()
                    .map(move |v| codec::row(&v, &fields, &format).map_err(pg)),
            )
        })
        .try_flatten()
}
