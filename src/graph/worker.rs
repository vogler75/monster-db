//! Bound the blocking phase of SQL planning and graph API requests together.
//! Dropping the outer future must also interrupt workers. Replicated command
//! application runs outside this scope and never depends on wall-clock time.
use super::{Error, Result};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

static WORKERS: Semaphore = Semaphore::const_new(4);
tokio::task_local! { static STOP: CancellationToken; }

pub fn check() -> Result<()> {
    if STOP
        .try_with(CancellationToken::is_cancelled)
        .unwrap_or(false)
    {
        Err(Error::new("57014", "graph operation cancelled"))
    } else {
        Ok(())
    }
}

pub async fn run<T: Send + 'static>(
    deadline_ms: u64,
    job: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let work = async move {
        let slot = WORKERS.acquire().await.map_err(Error::internal)?;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            STOP.sync_scope(cancel, || {
                check()?;
                job()
            })
        })
        .await
        .map_err(Error::internal)?
    };
    tokio::time::timeout(Duration::from_millis(deadline_ms), work)
        .await
        .map_err(|_| Error::new("57014", "graph operation timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancellation_reaches_the_blocking_worker() {
        let (ready, start) = tokio::sync::oneshot::channel();
        let (done, finish) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn(run(30_000, move || {
            ready.send(()).unwrap();
            let start = std::time::Instant::now();
            while check().is_ok() && start.elapsed() < Duration::from_secs(5) {
                std::thread::yield_now()
            }
            done.send(check().unwrap_err().code).unwrap();
            Ok(())
        }));
        start.await.unwrap();
        worker.abort();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), finish)
                .await
                .unwrap()
                .unwrap(),
            "57014"
        );
        run(10_000, check).await.unwrap();
    }
}
