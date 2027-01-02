//! redb holds only consensus records and the atomic snapshot pointer. Committed
//! table checkpoints live in immutable, independently verifiable Parquet files.
use super::{Entry, LogId, Types, Vote};
use crate::config::Config;
use openraft::{
    LogState, OptionalSend, RaftLogReader,
    storage::{IOFlushed, RaftLogStorage},
};
use parking_lot::Mutex;
use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::{
    fmt::Debug,
    fs::{self, File},
    io,
    ops::{Bound, RangeBounds},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
pub const FORMAT: u32 = 1;
pub fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_owned())
}

/// Checksum the versioned payload as well as relying on the database's durable commit.
pub fn encode<T: Serialize>(v: &T) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(256);
    bytes.extend([0; 32]);
    bytes.extend(FORMAT.to_be_bytes());
    rmp_serde::encode::write(&mut bytes, v).map_err(err)?;
    let checksum = Sha256::digest(&bytes[32..]);
    bytes[..32].copy_from_slice(&checksum);
    Ok(bytes)
}
pub fn decode<T: DeserializeOwned>(data: &[u8]) -> io::Result<T> {
    if data.len() < 36
        || data[32..36] != FORMAT.to_be_bytes()
        || data[..32] != Sha256::digest(&data[32..])[..]
    {
        return Err(invalid("invalid storage record version or checksum"));
    }
    rmp_serde::from_slice(&data[36..]).map_err(err)
}

#[derive(Default)]
pub struct Gate {
    #[cfg(feature = "test-controls")]
    pub armed: std::sync::atomic::AtomicBool,
    pub waiting: AtomicU64,
}
impl Gate {
    #[cfg(feature = "test-controls")]
    pub fn hold(&self, hold: bool) {
        self.armed.store(hold, Ordering::SeqCst);
    }
    #[cfg(feature = "test-controls")]
    fn pause(&self, index: u64) {
        while self.armed.load(Ordering::SeqCst) {
            self.waiting.store(index, Ordering::SeqCst);
            std::thread::park_timeout(std::time::Duration::from_millis(2));
        }
        self.waiting.store(0, Ordering::SeqCst);
    }
}

/// When the last committed log ID must reach disk.
enum CommitPolicy {
    /// The local node is permanently the only voter.
    SingleVoter,
    /// The last position confirmed by Raft, to include in the next append.
    Quorum(Mutex<Option<LogId>>),
    /// A disconnected passive must still serve its last applied state.
    Pair,
}

pub struct Disk {
    #[cfg(feature = "test-controls")]
    pub log_bytes_appended: AtomicU64,
    pub dir: PathBuf,
    pub cluster: String,
    pub id: u64,
    pub active: Option<crate::active::Policy>,
    /// Memory in bytes for the key index of time series.
    pub index_limit: usize,
    pub(crate) external: Arc<crate::external::Files>,
    /// Memory in bytes for the keys of ordinary tables.
    pub table_limit: usize,
    pub durable: AtomicU64,
    position: CommitPolicy,
    /// A quorum journal may have applied beyond its saved commit position.
    pub(super) recover_through: Option<LogId>,
    pub fault: Arc<std::sync::OnceLock<String>>,
    pub gate: Gate,
    pub latency: Mutex<VecDeque<f64>>,
    pub db: Database,
    _lock: File,
}
impl Disk {
    pub fn open(cfg: &Config) -> io::Result<Arc<Self>> {
        let dir = &cfg.data_dir;
        fs::create_dir_all(dir)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("node.lock"))?;
        lock.try_lock()
            .map_err(|_| err("node data directory already in use"))?;
        let path = dir.join("raft.redb");
        let marker = dir.join("storage.identity");
        let tables = dir.join("tables");
        fs::create_dir_all(&tables)?;
        let initialized = marker.try_exists()?;
        if !path.try_exists()? && (initialized || fs::read_dir(&tables)?.next().is_some()) {
            return Err(invalid("data files exist without consensus metadata"));
        }
        let identity = (
            cfg.cluster_id.clone(),
            cfg.node_id,
            cfg.database.clone(),
            cfg.single(),
        );
        let encoded_identity = if let Some(a) = &cfg.active_active {
            encode(&(identity, "active-active-v2", a.catalog_owner))?
        } else if cfg.pair() {
            encode(&(identity, "pair"))?
        } else {
            encode(&identity)?
        };
        if initialized
            && (fs::metadata(&marker)?.len() != encoded_identity.len() as u64
                || fs::read(&marker)? != encoded_identity)
        {
            return Err(invalid(
                "data directory belongs to another cluster, node or database, or its identity is damaged",
            ));
        }
        let mut builder = Database::builder();
        builder.set_cache_size(32 << 20);
        let db = builder.create(&path).map_err(err)?;
        let mut tx = db.begin_write().map_err(err)?;
        tx.set_durability(Durability::Immediate).map_err(err)?;
        let last;
        let recover_through;
        {
            let log = tx.open_table(LOG).map_err(err)?;
            let mut meta = tx.open_table(META).map_err(err)?;
            let previous = meta
                .get("identity")
                .map_err(err)?
                .map(|v| v.value().to_vec());
            if let Some(record) = previous {
                if record != encoded_identity {
                    return Err(invalid(
                        "data directory belongs to another cluster, node or database",
                    ));
                }
                // Earlier writers kept different measurement values for a
                // review. They can have applied different batches by now, so
                // replaying the rest by another rule would make them diverge.
                if cfg.dual() && meta.get("active_rule").map_err(err)?.is_none() {
                    return Err(invalid(
                        "active-active data of an earlier version cannot be upgraded in place, export a backup with that version and restore it into two fresh writers",
                    ));
                }
            } else {
                if initialized || !log.is_empty().map_err(err)? || !meta.is_empty().map_err(err)? {
                    return Err(invalid("consensus metadata missing its storage identity"));
                }
                meta.insert("identity", encoded_identity.as_slice())
                    .map_err(err)?;
                if cfg.dual() {
                    meta.insert(
                        "active_identity",
                        encode(&super::dual::Identity::fresh())?.as_slice(),
                    )
                    .map_err(err)?;
                    meta.insert("active_rule", encode(&"newest")?.as_slice())
                        .map_err(err)?;
                }
            }
            let purged = meta
                .get("purged")
                .map_err(err)?
                .map(|v| decode::<LogId>(v.value()))
                .transpose()?;
            let checkpoint = meta
                .get("checkpoint")
                .map_err(err)?
                .map(|v| super::machine::Manifest::decode(v.value()))
                .transpose()?
                .and_then(|m| m.meta.last_log_id);
            let committed = meta
                .get("committed")
                .map_err(err)?
                .map(|v| decode::<Option<LogId>>(v.value()))
                .transpose()?
                .flatten();
            // This is an integrity check, never authority to replay the tail.
            // Older databases and journals with synchronous positions omit it.
            let appended = meta
                .get("appended")
                .map_err(err)?
                .map(|v| decode::<LogId>(v.value()))
                .transpose()?;
            if let Some(first) = purged
                && checkpoint.is_none_or(|last| last.index < first.index)
            {
                return Err(invalid("purged log has no covering checkpoint"));
            }
            let mut expected = purged
                .map_or(Some(0), |p| p.index.checked_add(1))
                .ok_or_else(|| invalid("invalid purge index"))?;
            // Reject gaps and corrupt entries before joining or serving traffic.
            for item in log.iter().map_err(err)? {
                let (i, data) = item.map_err(err)?;
                let entry: Entry = decode(data.value())?;
                if i.value() != expected || entry.log_id.index != expected {
                    return Err(invalid("gap in Raft log"));
                }
                if committed.is_some_and(|id| id.index == expected && id != entry.log_id) {
                    return Err(invalid("committed log identity mismatch"));
                }
                if appended.is_some_and(|id| id.index == expected && id != entry.log_id) {
                    return Err(invalid("appended log identity mismatch"));
                }
                expected = expected
                    .checked_add(1)
                    .ok_or_else(|| invalid("invalid log index"))?;
            }
            // A snapshot can cover already-applied entries even when the
            // process crashed between installation and log garbage collection.
            if let Some(id) = committed
                && id.index >= expected
                && checkpoint.is_none_or(|s| s.index < id.index)
            {
                return Err(invalid("missing committed Raft log tail"));
            }
            if let Some(id) = appended
                && id.index >= expected
                && checkpoint.is_none_or(|s| s.index < id.index)
            {
                return Err(invalid("missing appended Raft log tail"));
            }
            recover_through = appended.filter(|id| {
                committed.is_none_or(|c| c.index < id.index)
                    && checkpoint.is_none_or(|s| s.index < id.index)
            });
            last = expected
                .saturating_sub(1)
                .max(checkpoint.map_or(0, |s| s.index));
        }
        tx.commit().map_err(err)?;
        // Distinguish a fresh directory from a lost log even if the first
        // Parquet checkpoint has not yet been written.
        if !initialized {
            use std::io::Write;
            let mut stage = tempfile::Builder::new()
                .prefix(".mdb-identity-")
                .tempfile_in(dir)?;
            stage.write_all(&encoded_identity)?;
            stage.as_file().sync_all()?;
            stage.persist_noclobber(&marker).map_err(err)?.sync_all()?;
        }
        crate::storage::sync_dir(dir).map_err(err)?;
        Ok(Arc::new(Self {
            #[cfg(feature = "test-controls")]
            log_bytes_appended: AtomicU64::new(0),
            cluster: cfg.cluster_id.clone(),
            active: crate::active::Policy::new(cfg),
            id: cfg.node_id,
            external: crate::external::Files::new(cfg),
            index_limit: usize::try_from(cfg.index_memory_bytes).unwrap_or(usize::MAX),
            table_limit: match cfg.table_memory_bytes {
                0 => usize::MAX,
                n => usize::try_from(n).unwrap_or(usize::MAX),
            },
            dir: dir.clone(),
            db,
            durable: AtomicU64::new(last),
            position: if cfg.single() || cfg.dual() {
                CommitPolicy::SingleVoter
            } else if cfg.pair() {
                CommitPolicy::Pair
            } else {
                CommitPolicy::Quorum(Mutex::new(None))
            },
            recover_through,
            fault: Arc::default(),
            _lock: lock,
            gate: Gate::default(),
            latency: Mutex::new(VecDeque::new()),
        }))
    }
    pub fn tables(&self) -> PathBuf {
        self.dir.join("tables")
    }
    #[cfg(feature = "test-controls")]
    pub fn sizes(&self) -> io::Result<(u64, u64, u64)> {
        let tx = self.db.begin_read().map_err(err)?;
        let log = tx
            .open_table(LOG)
            .map_err(err)?
            .stats()
            .map_err(err)?
            .stored_bytes();
        let meta = tx
            .open_table(META)
            .map_err(err)?
            .stats()
            .map_err(err)?
            .stored_bytes();
        Ok((log, meta, fs::metadata(self.dir.join("raft.redb"))?.len()))
    }
    pub fn read<T: DeserializeOwned>(&self, key: &str) -> io::Result<Option<T>> {
        let tx = self.db.begin_read().map_err(err)?;
        let meta = tx.open_table(META).map_err(err)?;
        meta.get(key)
            .map_err(err)?
            .map(|v| decode(v.value()))
            .transpose()
    }
    pub(super) fn checkpoint(&self) -> io::Result<Option<super::machine::Manifest>> {
        let tx = self.db.begin_read().map_err(err)?;
        let meta = tx.open_table(META).map_err(err)?;
        meta.get("checkpoint")
            .map_err(err)?
            .map(|v| super::machine::Manifest::decode(v.value()))
            .transpose()
    }
    /// Switch to a checkpoint. In the same transaction remember the names of
    /// files that it no longer needs. An uploaded Parquet file looks like any
    /// other, so a listing after a restart could not tell that it is ours.
    pub(super) fn switch(
        &self,
        manifest: &super::machine::Manifest,
        obsolete: &[String],
    ) -> io::Result<()> {
        let record = manifest.encode()?;
        let obsolete = (!obsolete.is_empty())
            .then(|| encode(&obsolete))
            .transpose()?;
        self.update(|t| {
            let mut meta = t.open_table(META).map_err(err)?;
            meta.insert("checkpoint", record.as_slice()).map_err(err)?;
            match &obsolete {
                Some(names) => meta.insert("obsolete", names.as_slice()).map_err(err)?,
                None => meta.remove("obsolete").map_err(err)?,
            };
            Ok(())
        })
        .map(drop)
    }
    pub fn write<T: Serialize>(&self, key: &str, value: &T) -> io::Result<()> {
        let bytes = encode(value)?;
        let _elapsed = self.update(|t| {
            t.open_table(META)
                .map_err(err)?
                .insert(key, bytes.as_slice())
                .map_err(err)?;
            Ok(())
        })?;
        #[cfg(feature = "test-controls")]
        if key == "committed" {
            crate::scan_stats::position_sync(_elapsed);
        }
        Ok(())
    }
    fn update(
        &self,
        f: impl FnOnce(&redb::WriteTransaction) -> io::Result<()>,
    ) -> io::Result<Duration> {
        let mut tx = self.db.begin_write().map_err(err)?;
        tx.set_durability(Durability::Immediate).map_err(err)?;
        f(&tx)?;
        let start = Instant::now();
        tx.commit().map_err(err)?;
        let elapsed = start.elapsed();
        #[cfg(feature = "test-controls")]
        crate::scan_stats::log_sync(elapsed);
        let mut samples = self.latency.lock();
        if samples.len() >= 1024 {
            samples.pop_front();
        }
        samples.push_back(elapsed.as_secs_f64() * 1000.);
        Ok(elapsed)
    }
    // Include the position in the same immediate transaction as the entries.
    // A quorum journal can record only a previously confirmed prefix.
    fn append_position(&self, tx: &redb::WriteTransaction, last: LogId) -> io::Result<()> {
        let committed = match &self.position {
            CommitPolicy::SingleVoter if last.leader_id.node_id == self.id => Some(last),
            CommitPolicy::Quorum(position) => *position.lock(),
            _ => return Ok(()),
        };
        let mut meta = tx.open_table(META).map_err(err)?;
        if matches!(self.position, CommitPolicy::Quorum(_)) {
            meta.insert("appended", encode(&last)?.as_slice())
                .map_err(err)?;
        }
        if let Some(id) = committed {
            meta.insert("committed", encode(&Some(id))?.as_slice())
                .map_err(err)?;
        }
        Ok(())
    }
    fn last(&self) -> io::Result<LogState<Types>> {
        let tx = self.db.begin_read().map_err(err)?;
        let meta = tx.open_table(META).map_err(err)?;
        let purged = meta
            .get("purged")
            .map_err(err)?
            .map(|v| decode::<LogId>(v.value()))
            .transpose()?;
        let tail = tx
            .open_table(LOG)
            .map_err(err)?
            .last()
            .map_err(err)?
            .map(|(_, v)| decode::<Entry>(v.value()))
            .transpose()?
            .map(|e| e.log_id);
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id: tail.or(purged),
        })
    }
}
#[derive(Clone)]
pub struct Log(pub Arc<Disk>);
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(err)?
}
impl Log {
    async fn store<T: Serialize + Send + 'static>(
        &self,
        key: &'static str,
        value: T,
    ) -> io::Result<()> {
        let disk = self.0.clone();
        blocking(move || disk.write(key, &value)).await
    }
    async fn entries(
        &self,
        lo: Bound<u64>,
        hi: Bound<u64>,
        limited: bool,
    ) -> io::Result<Vec<Entry>> {
        let disk = self.0.clone();
        blocking(move || {
            let tx = disk.db.begin_read().map_err(err)?;
            let log = tx.open_table(LOG).map_err(err)?;
            let mut out = vec![];
            let mut size = 0;
            for kv in log.range::<u64>((lo, hi)).map_err(err)? {
                let (_, bytes) = kv.map_err(err)?;
                if limited && !out.is_empty() && size + bytes.value().len() > 8 << 20 {
                    break;
                }
                out.push(decode(bytes.value())?);
                size += bytes.value().len();
            }
            Ok(out)
        })
        .await
    }
}
impl RaftLogReader<Types> for Log {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<Entry>> {
        self.entries(
            range.start_bound().cloned(),
            range.end_bound().cloned(),
            false,
        )
        .await
    }
    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        self.entries(Bound::Included(start), Bound::Excluded(end), true)
            .await
    }
    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        self.0.read("vote")
    }
}
impl RaftLogStorage<Types> for Log {
    type LogReader = Self;
    async fn get_log_state(&mut self) -> io::Result<LogState<Types>> {
        self.0.last()
    }
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        self.store("vote", *vote).await
    }
    async fn save_committed(&mut self, id: Option<LogId>) -> io::Result<()> {
        match (&self.0.position, id) {
            // In these fixed one-voter journals a local append and its
            // quorum become durable in the very same transaction.
            (CommitPolicy::SingleVoter, Some(id)) if id.leader_id.node_id == self.0.id => {
                return Ok(());
            }
            (CommitPolicy::Quorum(position), id) => {
                *position.lock() = id;
                if id.is_some() {
                    return Ok(());
                }
            }
            _ => {}
        }
        self.store("committed", id).await
    }
    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        if let CommitPolicy::Quorum(position) = &self.0.position
            && let Some(id) = *position.lock()
        {
            return Ok(Some(id));
        }
        Ok(self.0.read("committed")?.flatten())
    }
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Types>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let batch = entries.into_iter().collect::<Vec<_>>();
        let disk = self.0.clone();
        let result = blocking(move || {
            #[cfg(feature = "test-controls")]
            let mut size = 0;
            disk.update(|tx| {
                if disk.fault.get().is_some() {
                    return Err(invalid("refusing replication on damaged storage"));
                }
                let mut log = tx.open_table(LOG).map_err(err)?;
                for e in &batch {
                    let payload = encode(e)?;
                    #[cfg(feature = "test-controls")]
                    {
                        size += payload.len() as u64 + 8;
                    }
                    log.insert(e.log_id.index, payload.as_slice())
                        .map_err(err)?;
                }
                drop(log);
                if let Some(last) = batch.last() {
                    disk.append_position(tx, last.log_id)?;
                }
                // Pause after the entire write set is staged and immediately
                // before committing the durable transaction. No Tokio worker
                // is blocked. No success can be sent while the gate is armed.
                #[cfg(feature = "test-controls")]
                if let Some(e) = batch
                    .iter()
                    .find(|e| matches!(e.payload, openraft::EntryPayload::Normal(_)))
                {
                    disk.gate.pause(e.log_id.index);
                    if crate::faults::take(crate::faults::NO_SPACE) {
                        return Err(io::Error::from(io::ErrorKind::StorageFull));
                    }
                }
                Ok(())
            })?;
            #[cfg(feature = "test-controls")]
            disk.log_bytes_appended.fetch_add(size, Ordering::Relaxed);
            if let Some(e) = batch.last() {
                disk.durable.store(e.log_id.index, Ordering::Release)
            }
            Ok(())
        })
        .await;
        // Never signal a successful flush before the durable transaction commits.
        callback.io_completed(result.as_ref().map(|_| ()).map_err(err));
        result
    }
    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        let disk = self.0.clone();
        blocking(move || {
            let first = last.map_or(0, |v| v.index + 1);
            disk.update(|tx| {
                tx.open_table(LOG)
                    .map_err(err)?
                    .retain_in(first.., |_, _| false)
                    .map_err(err)?;
                if matches!(disk.position, CommitPolicy::Quorum(_)) {
                    let mut meta = tx.open_table(META).map_err(err)?;
                    if let Some(id) = last {
                        meta.insert("appended", encode(&id)?.as_slice())
                            .map_err(err)?;
                    } else {
                        meta.remove("appended").map_err(err)?;
                    }
                }
                Ok(())
            })?;
            disk.durable
                .store(first.saturating_sub(1), Ordering::Release);
            Ok(())
        })
        .await
    }
    async fn purge(&mut self, id: LogId) -> io::Result<()> {
        let disk = self.0.clone();
        blocking(move || {
            disk.update(|tx| {
                tx.open_table(LOG)
                    .map_err(err)?
                    .retain_in(..=id.index, |_, _| false)
                    .map_err(err)?;
                tx.open_table(META)
                    .map_err(err)?
                    .insert("purged", encode(&id)?.as_slice())
                    .map_err(err)?;
                Ok(())
            })?;
            disk.durable.fetch_max(id.index, Ordering::Release);
            Ok(())
        })
        .await
    }
}

// Apply a persisted emergency operation before constructing Raft. A crash either
// leaves the intent intact or publishes the new log and role together.
impl Disk {
    pub(super) fn take_over(&self, c: &Config, record: &impl Serialize) -> io::Result<()> {
        let last = self
            .last()?
            .last_log_id
            .ok_or_else(|| invalid("no log to promote"))?;
        let old_vote = self.read::<Vote>("vote")?.map_or(0, |v| v.leader_id.term);
        let term = old_vote
            .max(last.leader_id.term)
            .checked_add(1)
            .ok_or_else(|| invalid("term exhausted"))?;
        let id = LogId::new(
            openraft::alias::CommittedLeaderIdOf::<Types> {
                term,
                node_id: c.node_id,
            },
            last.index
                .checked_add(1)
                .ok_or_else(|| invalid("index exhausted"))?,
        );
        let nodes = c.initial().map_err(err)?;
        let membership =
            openraft::Membership::new(vec![std::collections::BTreeSet::from([c.node_id])], nodes)
                .map_err(err)?;
        let entry = Entry {
            log_id: id,
            payload: openraft::EntryPayload::Membership(membership),
        };
        self.update(|t| {
            t.open_table(LOG)
                .map_err(err)?
                .insert(id.index, encode(&entry)?.as_slice())
                .map_err(err)?;
            let mut m = t.open_table(META).map_err(err)?;
            m.insert(
                "vote",
                encode(&Vote::new_committed(term, c.node_id))?.as_slice(),
            )
            .map_err(err)?;
            m.insert("committed", encode(&Some(id))?.as_slice())
                .map_err(err)?;
            m.insert("pair", encode(record)?.as_slice()).map_err(err)?;
            m.insert("pair_fresh", encode(&true)?.as_slice())
                .map_err(err)?;
            m.remove("pair_promote").map_err(err)?;
            Ok(())
        })?;
        self.durable.store(id.index, Ordering::Release);
        Ok(())
    }
    // Archive a fenced history before accepting the winner's snapshot. Copy
    // redb records transactionally, never copy an open database file.
    pub(super) fn rejoin(&self, epoch: u64, record: &impl Serialize) -> io::Result<()> {
        let root = self.dir.join("diverged");
        fs::create_dir_all(&root)?;
        let dest = root.join(epoch.to_string());
        if !dest.exists() {
            let tmp = tempfile::Builder::new()
                .prefix("staging-")
                .tempdir_in(&root)?;
            let tables = tmp.path().join("tables");
            fs::create_dir(&tables)?;
            // Uploads and packs have no system columns, but the checkpoint
            // names those that it needs.
            let dir = self.tables();
            let manifest = self.checkpoint()?;
            let needed = manifest
                .iter()
                .flat_map(|m| m.image.files())
                .map(|f| f.path(&dir).map_err(err))
                .collect::<io::Result<std::collections::HashSet<_>>>()?;
            for e in fs::read_dir(&dir)? {
                let path = e?.path();
                if needed.contains(&path) || crate::storage::is_segment(&path) {
                    let target = tables.join(path.file_name().unwrap());
                    fs::hard_link(&path, &target)
                        .or_else(|_| fs::copy(&path, &target).map(|_| ()))?;
                }
            }
            crate::storage::sync_dir(&tables).map_err(err)?;
            fs::copy(
                self.dir.join("storage.identity"),
                tmp.path().join("storage.identity"),
            )?;
            {
                let db = Database::create(tmp.path().join("raft.redb")).map_err(err)?;
                let saved = db.begin_write().map_err(err)?;
                let src = self.db.begin_read().map_err(err)?;
                {
                    let mut log = saved.open_table(LOG).map_err(err)?;
                    for e in src.open_table(LOG).map_err(err)?.iter().map_err(err)? {
                        let (key, data) = e.map_err(err)?;
                        log.insert(key.value(), data.value()).map_err(err)?;
                    }
                    let mut meta = saved.open_table(META).map_err(err)?;
                    for e in src.open_table(META).map_err(err)?.iter().map_err(err)? {
                        let (key, data) = e.map_err(err)?;
                        if key.value() != "pair_rejoin" {
                            meta.insert(key.value(), data.value()).map_err(err)?;
                        }
                    }
                }
                saved.commit().map_err(err)?;
            }
            fs::rename(tmp.path(), &dest)?;
            let _ = tmp.keep();
            crate::storage::sync_dir(&root).map_err(err)?;
        }
        #[cfg(feature = "test-controls")]
        crate::faults::crash(crate::faults::PAIR_ARCHIVE);
        let mut history = self.read::<Vec<u64>>("pair_history")?.unwrap_or_default();
        history.push(epoch);
        self.update(|t| {
            t.open_table(LOG)
                .map_err(err)?
                .retain(|_, _| false)
                .map_err(err)?;
            let mut meta = t.open_table(META).map_err(err)?;
            meta.retain(|key, _| key == "identity").map_err(err)?;
            meta.insert("pair", encode(record)?.as_slice())
                .map_err(err)?;
            meta.insert("pair_history", encode(&history)?.as_slice())
                .map_err(err)?;
            Ok(())
        })?;
        self.durable.store(0, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn journal(yaml: &str) -> (tempfile::TempDir, Config, Log) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.yaml");
        fs::write(&path, yaml).unwrap();
        let config = Config::load(&path).unwrap();
        let log = Log(Disk::open(&config).unwrap());
        (dir, config, log)
    }

    async fn append(log: &mut Log, node_id: u64, index: u64) -> LogId {
        let id = LogId::new(
            openraft::alias::CommittedLeaderIdOf::<Types> { term: 1, node_id },
            index,
        );
        let entry = Entry {
            log_id: id,
            payload: openraft::EntryPayload::Blank,
        };
        log.append([entry], IOFlushed::noop()).await.unwrap();
        id
    }

    #[tokio::test]
    async fn fixed_voter_saves_position_in_the_append() {
        for yaml in [
            include_str!("../../examples/standalone.yaml"),
            include_str!("../../examples/active-active-2.yaml"),
        ] {
            let (_dir, cfg, mut log) = journal(yaml);
            let id = append(&mut log, cfg.node_id, 0).await;
            log.save_committed(Some(id)).await.unwrap();
            assert_eq!(log.0.latency.lock().len(), 1);
            drop(log);
            let mut reopened = Log(Disk::open(&cfg).unwrap());
            assert_eq!(reopened.read_committed().await.unwrap(), Some(id));
        }
    }

    #[tokio::test]
    async fn quorum_saves_only_a_confirmed_position_with_the_next_append() {
        let (_dir, cfg, mut log) = journal(include_str!("../../examples/cluster.yaml"));
        let first = append(&mut log, 1, 0).await;
        log.save_committed(Some(first)).await.unwrap();
        let second = append(&mut log, 1, 1).await;
        log.save_committed(Some(second)).await.unwrap();
        assert_eq!(log.read_committed().await.unwrap(), Some(second));
        assert_eq!(log.0.latency.lock().len(), 2);
        drop(log);
        let mut log = Log(Disk::open(&cfg).unwrap());
        assert_eq!(log.read_committed().await.unwrap(), Some(first));
        assert_eq!(log.0.recover_through, Some(second));
        log.save_committed(Some(second)).await.unwrap();
        let uncommitted = append(&mut log, 1, 2).await;
        drop(log);
        let mut log = Log(Disk::open(&cfg).unwrap());
        assert_eq!(log.read_committed().await.unwrap(), Some(second));
        assert_eq!(log.0.recover_through, Some(uncommitted));
        log.truncate_after(Some(second)).await.unwrap();
        drop(log);
        let mut log = Log(Disk::open(&cfg).unwrap());
        assert_eq!(log.0.recover_through, None);
        assert_eq!(log.get_log_state().await.unwrap().last_log_id, Some(second));
    }

    #[tokio::test]
    async fn quorum_detects_loss_of_the_last_append_before_position_sync() {
        let (_dir, cfg, mut log) = journal(include_str!("../../examples/cluster.yaml"));
        let id = append(&mut log, 1, 0).await;
        log.save_committed(Some(id)).await.unwrap();
        let tx = log.0.db.begin_write().unwrap();
        tx.open_table(LOG).unwrap().remove(id.index).unwrap();
        tx.commit().unwrap();
        drop(log);
        let e = Disk::open(&cfg).err().unwrap();
        assert!(e.to_string().contains("missing appended"), "{e}");
    }

    #[tokio::test]
    async fn quorum_rejects_a_different_term_at_the_recorded_tail() {
        let (_dir, cfg, mut log) = journal(include_str!("../../examples/cluster.yaml"));
        let mut id = append(&mut log, 1, 0).await;
        id.leader_id.term += 1;
        log.0.write("appended", &id).unwrap();
        drop(log);
        let e = Disk::open(&cfg).err().unwrap();
        assert!(
            e.to_string().contains("appended log identity mismatch"),
            "{e}"
        );
    }

    #[tokio::test]
    async fn pair_keeps_its_applied_position_and_promotes_the_received_tail_atomically() {
        let (_dir, cfg, mut log) = journal(include_str!("../../examples/pair.yaml"));
        let id = append(&mut log, 2, 0).await;
        log.save_committed(Some(id)).await.unwrap();
        let tail = append(&mut log, 2, 1).await;
        log.save_vote(&Vote::new_committed(3, 2)).await.unwrap();
        drop(log);
        let mut log = Log(Disk::open(&cfg).unwrap());
        assert_eq!(log.read_committed().await.unwrap(), Some(id));
        assert_eq!(log.0.recover_through, None);
        log.0.write("pair_promote", &3u64).unwrap();
        log.0.take_over(&cfg, &3u64).unwrap();
        drop(log);
        let mut log = Log(Disk::open(&cfg).unwrap());
        let promoted = log.read_committed().await.unwrap().unwrap();
        assert_eq!(promoted.index, tail.index + 1);
        assert_eq!(promoted.leader_id.term, 4);
        assert_eq!(
            log.read_vote().await.unwrap(),
            Some(Vote::new_committed(4, cfg.node_id))
        );
        assert_eq!(
            log.get_log_state().await.unwrap().last_log_id,
            Some(promoted)
        );
        assert_eq!(log.0.read::<u64>("pair").unwrap(), Some(3));
        assert_eq!(log.0.read::<u64>("pair_promote").unwrap(), None);
    }

    #[test]
    fn rejects_torn_or_corrupt_record() {
        let mut data = encode(&vec![1, 2, 3]).unwrap();
        assert_eq!(decode::<Vec<i32>>(&data).unwrap(), [1, 2, 3]);
        assert!(decode::<Vec<i32>>(&data[..data.len() - 1]).is_err());
        data[37] ^= 1;
        assert!(decode::<Vec<i32>>(&data).is_err());
    }

    #[test]
    fn refuses_active_active_data_of_the_former_conflict_review() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.yaml");
        fs::write(&path, include_str!("../../examples/active-active-1.yaml")).unwrap();
        let config = Config::load(&path).unwrap();
        drop(Disk::open(&config).unwrap());
        drop(Disk::open(&config).unwrap());
        // Writers of 0.4 have no such record.
        let db = Database::create(config.data_dir.join("raft.redb")).unwrap();
        let tx = db.begin_write().unwrap();
        tx.open_table(META).unwrap().remove("active_rule").unwrap();
        tx.commit().unwrap();
        drop(db);
        for _ in 0..2 {
            let e = Disk::open(&config).err().unwrap().to_string();
            assert!(e.contains("cannot be upgraded in place"), "{e}");
        }
    }
}
