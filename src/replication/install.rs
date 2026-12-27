//! Receiving side of a snapshot transfer. Checksums and loading continue in
//! the background while the leader polls, so no fixed limit applies to them.
//! A repeated request joins the running work instead of starting it again.
use super::{
    Types, Vote,
    cluster::Replica,
    log::{decode, encode, err},
    machine::Manifest,
};
use axum::body::Body;
use futures::StreamExt;
use openraft::{Snapshot, raft::SnapshotResponse};
use serde::{Deserialize, Serialize};
use std::{
    io,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{io::AsyncWriteExt, sync::Notify, time::timeout};

/// Answer of the receiver. A failure of the job itself is final.
pub type Reply<T> = Result<Progress<T>, String>;
#[derive(Serialize, Deserialize)]
pub struct Progress<T> {
    /// Files processed so far. The leader waits as long as this grows.
    pub files: u64,
    pub result: Option<T>,
}
struct Job<T> {
    files: AtomicU64,
    cancelled: AtomicBool,
    result: OnceLock<Result<T, String>>,
    done: Notify,
}
impl<T> Default for Job<T> {
    fn default() -> Self {
        Self {
            files: AtomicU64::new(0),
            cancelled: AtomicBool::new(false),
            result: OnceLock::new(),
            done: Notify::new(),
        }
    }
}
impl<T: Clone> Job<T> {
    fn finish(&self, result: io::Result<T>) {
        let _ = self.result.set(result.map_err(|e| e.to_string()));
        self.done.notify_waiters();
    }
    fn failed(&self) -> bool {
        matches!(self.result.get(), Some(Err(_)))
    }
    async fn poll(&self) -> Reply<T> {
        let done = self.done.notified();
        tokio::pin!(done);
        done.as_mut().enable();
        if self.result.get().is_none() {
            let _ = timeout(Duration::from_secs(1), done).await;
        }
        Ok(Progress {
            files: self.files.load(Ordering::Acquire),
            result: self.result.get().cloned().transpose()?,
        })
    }
}
pub struct Incoming {
    id: String,
    vote: Vote,
    /// Taken by the installation.
    manifest: Option<Manifest>,
    missing: Arc<Job<Vec<String>>>,
    install: Option<Arc<Job<SnapshotResponse<Types>>>>,
}
impl Drop for Incoming {
    fn drop(&mut self) {
        self.missing.cancelled.store(true, Ordering::Release);
    }
}
type Missing = Reply<Vec<String>>;

/// Find out which files have to be sent.
pub async fn start(n: Replica, body: &[u8]) -> io::Result<Vec<u8>> {
    let (vote, manifest): (Vote, Manifest) = decode(body)?;
    manifest.check(&n.store.disk)?;
    if manifest.id.len() != 32 || !manifest.id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(err("bad snapshot ID"));
    }
    let job = {
        let mut slot = n.receiving.lock().await;
        if let Some(old) = slot.as_ref() {
            let same = old.id == manifest.id && old.vote == vote;
            if let Some(install) = &old.install {
                // All files have arrived. Continue with the finish request.
                if same && !install.failed() {
                    return encode::<Missing>(&Ok(Progress {
                        files: 0,
                        result: Some(vec![]),
                    }));
                }
                if install.result.get().is_none() {
                    return encode::<Missing>(&Err("another snapshot is being installed".into()));
                }
            } else if same && old.missing.result.get().is_none() {
                let job = old.missing.clone();
                drop(slot);
                return encode(&job.poll().await);
            }
        }
        let dir = n.store.disk.tables();
        let parts = manifest.image.files().cloned().collect::<Vec<_>>();
        // Install the pin set before checking existing files, under the same lock
        // used for garbage collection. An interrupted attempt is replaced on retry.
        let pins = parts
            .iter()
            .map(|p| p.path(&dir).map_err(err))
            .collect::<io::Result<_>>()?;
        n.store.pin_incoming(pins);
        let total = parts
            .iter()
            .try_fold(0u64, |sum, p| sum.checked_add(p.size))
            .ok_or_else(|| err("invalid snapshot size"))?;
        n.store.transfer_bytes.store(0, Ordering::Release);
        n.store.transfer_total.store(total, Ordering::Release);
        n.store
            .transfer_index
            .store(manifest.image.index, Ordering::Release);
        let job = Arc::new(Job::default());
        *slot = Some(Incoming {
            id: manifest.id.clone(),
            vote,
            manifest: Some(manifest),
            missing: job.clone(),
            install: None,
        });
        let running = job.clone();
        let store = n.store.clone();
        tokio::task::spawn_blocking(move || {
            let find = || {
                let mut missing = vec![];
                for part in parts {
                    if running.cancelled.load(Ordering::Acquire) {
                        return Err(err("snapshot replaced"));
                    }
                    if part.path(&dir).map_err(err)?.exists() {
                        store.checked.verify(&part, &dir).map_err(err)?;
                        store.transfer_bytes.fetch_add(part.size, Ordering::AcqRel);
                    } else {
                        missing.push(part.hash)
                    }
                    running.files.fetch_add(1, Ordering::AcqRel);
                }
                Ok(missing)
            };
            running.finish(find());
        });
        job
    };
    encode(&job.poll().await)
}
/// Progress of the check that `start` began.
pub async fn check(n: Replica, body: &[u8]) -> io::Result<Vec<u8>> {
    let id: String = decode(body)?;
    let job = n
        .receiving
        .lock()
        .await
        .as_ref()
        .filter(|s| s.id == id)
        .map(|s| s.missing.clone());
    encode::<Missing>(&match job {
        Some(job) => job.poll().await,
        None => Err("inactive snapshot".into()),
    })
}
pub async fn file(n: &Replica, id: &str, hash: &str, body: Body) -> io::Result<()> {
    let part = {
        let guard = n.receiving.lock().await;
        let m = guard
            .as_ref()
            .filter(|s| s.id == id)
            .and_then(|s| s.manifest.as_ref())
            .ok_or_else(|| err("inactive snapshot"))?;
        m.image
            .files()
            .find(|p| p.hash == hash)
            .cloned()
            .ok_or_else(|| err("unknown snapshot file"))?
    };
    let dir = n.store.disk.tables();
    let tmp = crate::storage::stage(&dir)?;
    let mut dest = tokio::fs::File::from_std(tmp.reopen()?);
    let mut stream = body.into_data_stream();
    let mut left = part.size;
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.map_err(err)?;
        left = left
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| err("oversize segment"))?;
        dest.write_all(&bytes).await?;
        #[cfg(feature = "test-controls")]
        if left > 0 || n.store.transfer_bytes.load(Ordering::Acquire) > 0 {
            crate::faults::crash(crate::faults::SNAPSHOT);
        }
        if n.net.isolated.load(Ordering::Acquire) {
            return Err(err("network isolated"));
        }
    }
    if left != 0 {
        return Err(err("incomplete segment"));
    }
    dest.flush().await?;
    drop(dest);
    let size = part.size;
    let store = n.store.clone();
    tokio::task::spawn_blocking(move || {
        let path = part.publish(tmp, &dir)?;
        store.checked.note(&part, &path);
        Ok::<_, crate::error::Error>(())
    })
    .await
    .map_err(err)?
    .map_err(err)?;
    n.store.transfer_bytes.fetch_add(size, Ordering::Release);
    Ok(())
}
/// Load and install the complete snapshot, or report how far that is.
pub async fn finish(n: Replica, body: &[u8]) -> io::Result<Vec<u8>> {
    type Installed = Reply<SnapshotResponse<Types>>;
    let id: String = decode(body)?;
    let job = {
        let mut slot = n.receiving.lock().await;
        let Some(incoming) = slot.as_mut().filter(|s| s.id == id) else {
            return encode::<Installed>(&Err("inactive snapshot".into()));
        };
        match (&incoming.install, incoming.manifest.take()) {
            (Some(job), _) => job.clone(),
            (None, Some(manifest)) => {
                let job = Arc::new(Job::default());
                incoming.install = Some(job.clone());
                let vote = incoming.vote;
                let running = job.clone();
                let node = n.clone();
                tokio::spawn(async move {
                    let result = install(&node, vote, manifest, &running).await;
                    if let Err(e) = &result {
                        tracing::warn!("snapshot installation failed: {e}");
                    }
                    running.finish(result);
                });
                job
            }
            (None, None) => return encode::<Installed>(&Err("inactive snapshot".into())),
        }
    };
    encode(&job.poll().await)
}
async fn install(
    n: &Replica,
    vote: Vote,
    manifest: Manifest,
    job: &Arc<Job<SnapshotResponse<Types>>>,
) -> io::Result<SnapshotResponse<Types>> {
    let _install = n.store.work.install.start();
    let store = n.store.clone();
    let running = job.clone();
    let meta = manifest.meta.clone();
    let index = manifest.image.index;
    tracing::info!(index, "installing a snapshot from the leader");
    let snapshot = tokio::task::spawn_blocking(move || {
        manifest.load_with(&store.disk, &|part| {
            #[cfg(feature = "test-controls")]
            crate::faults::slow_verify();
            let path = store.checked.verify(part, &store.disk.tables())?;
            running.files.fetch_add(1, Ordering::AcqRel);
            Ok(path)
        })
    })
    .await
    .map_err(err)??;
    let response = n
        .raft
        .install_full_snapshot(vote, Snapshot { meta, snapshot })
        .await
        .map_err(err)?;
    n.store.transfer_total.store(0, Ordering::Release);
    n.store.incoming.lock().clear();
    n.store.checked.clear();
    tracing::info!(index, "snapshot installed");
    Ok(response)
}
