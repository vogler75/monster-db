//! Raft state machine and atomic checkpoint publication.
use super::{
    LogId, Membership, Meta, Types,
    log::{Disk, FORMAT, err},
};
use crate::{
    activity::{Phase, Startup},
    config::StartupVerification,
    engine::{Applied, Image, State},
    storage::Block,
};
use arc_swap::ArcSwap;
use futures::{Stream, StreamExt};
use openraft::{
    EntryPayload, OptionalSend, RaftSnapshotBuilder, Snapshot,
    alias::SnapshotOf,
    storage::{EntryResponder, RaftStateMachine},
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    io,
    path::PathBuf,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

/// Neutral log target for local files. Every mode loads them, also standalone.
const LOG: &str = "monsterdb::storage";

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1 << 20) as f64
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub format: u32,
    pub id: String,
    pub cluster: String,
    pub meta: Meta,
    pub image: Image,
}
/// Marks a checkpoint with a map of packs. A version that does not know packs
/// expects a number here and refuses to start, instead of missing files.
const PACKED: &str = "packs-v1";
impl Manifest {
    /// The record of a checkpoint. Without packs it is the plain manifest that
    /// earlier versions write.
    pub(crate) fn encode(&self) -> io::Result<Vec<u8>> {
        let map = crate::pack::Map::of(&self.image);
        if map.is_empty() {
            return super::log::encode(self);
        }
        super::log::encode(&(PACKED, self, map))
    }
    pub(crate) fn decode(record: &[u8]) -> io::Result<Self> {
        // The content is an array, of three elements with a map and of five in
        // a plain manifest.
        const WITH_MAP: u8 = 0x93;
        if record.get(36) != Some(&WITH_MAP) {
            return super::log::decode(record);
        }
        let (kind, mut manifest, map): (String, Self, crate::pack::Map) =
            super::log::decode(record)?;
        if kind != PACKED {
            return Err(err("unknown kind of checkpoint"));
        }
        map.apply(&mut manifest.image).map_err(err)?;
        Ok(manifest)
    }
    pub fn check(&self, disk: &Disk) -> io::Result<()> {
        if self.format != FORMAT
            || self.cluster != disk.cluster
            || self.meta.last_log_id.map_or(0, |v| v.index) != self.image.index
        {
            return Err(err("incompatible snapshot"));
        }
        Ok(())
    }
    pub fn load(self, disk: &Disk) -> io::Result<Package> {
        let dir = disk.tables();
        self.load_with(disk, &|part| part.verify(&dir))
    }
    /// Load at server start. This can take minutes, in particular if it checksums
    /// every file, so report progress at regular intervals. A quick start only
    /// checks the size of table files and leaves their checksums to the sweep.
    fn load_reporting(
        self,
        disk: &Disk,
        mode: StartupVerification,
        startup: &Startup,
    ) -> io::Result<Package> {
        let full = mode == StartupVerification::Full;
        let add = |(n, sum): (u64, u64), f: &crate::storage::Segment| (n + 1, sum + f.size);
        let (total, size) = self.image.files().fold((0, 0), add);
        let (tables, table_size) = self.image.table_files().fold((0, 0), add);
        // Retry and delivery files load first and do not report on their own.
        let done = (total - tables, size - table_size);
        startup.load(!full, done, (total, size));
        tracing::info!(
            target: LOG,
            "{} {total} Parquet files ({:.1} MiB)",
            if full {
                "loading and verifying"
            } else {
                "loading and checking only the size of"
            },
            mib(size)
        );
        let reported = Mutex::new(Instant::now());
        let dir = disk.tables();
        let package = self.load_with(disk, &|f| {
            let path = if full {
                f.verify(&dir)?
            } else {
                f.check_size(&dir)?
            };
            #[cfg(feature = "test-controls")]
            crate::faults::slow_start();
            let (files, bytes) = startup.advance(f.size);
            let mut last = reported.lock();
            if last.elapsed() >= Duration::from_secs(5) {
                *last = Instant::now();
                tracing::info!(
                    target: LOG,
                    "{} {files} of {total} Parquet files ({:.1} of {:.1} MiB, {:.0}%)",
                    if full { "verified" } else { "checked the size of" },
                    mib(bytes),
                    mib(size),
                    bytes as f64 * 100. / size.max(1) as f64
                );
            }
            Ok(path)
        })?;
        if !full {
            // Loading reads retry and delivery files in full and has verified them.
            let databases = package.state.databases.values();
            for file in databases
                .flat_map(|d| d.tables.values())
                .flat_map(|t| t.files())
            {
                file.defer();
            }
        }
        Ok(package)
    }
    pub(super) fn load_with(
        self,
        disk: &Disk,
        verify: &(dyn Fn(&crate::storage::Segment) -> crate::error::Result<PathBuf> + Sync),
    ) -> io::Result<Package> {
        self.check(disk)?;
        let mut state = self
            .image
            .load_with(&disk.tables(), disk.index_limit, verify)
            .map_err(err)?;
        state.attach_external(&disk.external);
        Ok(Package {
            manifest: Arc::new(self),
            state: Arc::new(state),
        })
    }
}
/// Holding a Package pins the exact files for an ongoing snapshot or backup.
#[derive(Clone, Debug)]
pub struct Package {
    pub manifest: Arc<Manifest>,
    pub state: Arc<State>,
}
impl Package {
    fn snapshot(self) -> SnapshotOf<Types, Self> {
        Snapshot {
            meta: self.manifest.meta.clone(),
            snapshot: self,
        }
    }
}
struct Header {
    meta: Meta,
    current: Option<Package>,
    retired: HashMap<PathBuf, Vec<Weak<Block>>>,
}
pub struct Store {
    pub(crate) work: crate::activity::Background,
    pub(crate) slices: crate::slices::Slices,
    /// Consolidated files for the next checkpoint.
    pub(crate) compacted: Mutex<Vec<Arc<crate::compact::Done>>>,
    pub disk: Arc<Disk>,
    pub state: ArcSwap<State>,
    header: Mutex<Header>,
    pub serial: tokio::sync::Mutex<()>,
    /// Snapshots received since this process started. Each one replaces the
    /// state without applying the skipped log entries.
    pub installed: AtomicU64,
    pub compaction_requested: AtomicU64,
    pub compaction_published: AtomicU64,
    /// Also protect already verified segments on the receiving side until
    /// OpenRaft has finished accepting the snapshot.
    pub incoming: Mutex<HashSet<PathBuf>>,
    pub checked: crate::storage::Checked,
    pub checkpoint: AtomicU64,
    pub points: AtomicU64,
    pub transfer_bytes: AtomicU64,
    pub transfer_total: AtomicU64,
    pub transfer_index: AtomicU64,
}
impl Store {
    pub fn open(
        disk: Arc<Disk>,
        db: &str,
        mode: StartupVerification,
        startup: &Startup,
    ) -> io::Result<Arc<Self>> {
        let begun = Instant::now();
        let current = disk
            .checkpoint()?
            .map(|m| m.load_reporting(&disk, mode, startup))
            .transpose()?;
        let (meta, mut state) = current
            .as_ref()
            .map(|p| (p.manifest.meta.clone(), p.state.clone()))
            .unwrap_or_else(|| {
                let mut state = State::initial(db);
                state.attach_external(&disk.external);
                (Meta::default(), Arc::new(state))
            });
        if current.is_none()
            && let Some(policy) = &disk.active
        {
            Arc::make_mut(&mut state).dual = Some(crate::active::Journal::new(
                policy.clone(),
                "empty-v1".into(),
            ));
        }
        if state.dual.as_ref().map(|d| &d.policy) != disk.active.as_ref() {
            return Err(err(
                "active-active checkpoint policy or writer identity mismatch",
            ));
        }
        if let Some(j) = &state.dual {
            j.validate_catalog(&state).map_err(err)?;
        }
        let height = state.index;
        for file in state.files() {
            file.protect(&disk.fault);
        }
        let (files, bytes) = state
            .files()
            .fold((0u64, 0u64), |(n, sum), b| (n + 1, sum + b.meta.size));
        tracing::info!(
            target: LOG,
            "{} {files} Parquet files ({:.1} MiB) in {:.2} s",
            match mode {
                StartupVerification::Full => "loaded and verified",
                StartupVerification::Quick => "loaded and checked only the size of",
            },
            mib(bytes),
            begun.elapsed().as_secs_f64()
        );
        // Never install files by directory listing. An interrupted manifest
        // switch can leave a verified, unreachable segment behind. Defer its
        // reclamation until publication, so a resuming peer may still reuse it.
        startup.enter(Phase::CheckingLeftovers);
        tracing::info!(target: LOG, "checking for leftover files");
        let live = state.files().map(|b| &b.path).collect::<HashSet<_>>();
        let mut retired = HashMap::new();
        for item in std::fs::read_dir(disk.tables())? {
            let item = item?;
            if !item.file_type()?.is_file() {
                continue;
            }
            let path = item.path();
            if item
                .file_name()
                .to_str()
                .is_some_and(crate::storage::is_stage)
            {
                std::fs::remove_file(path)?;
            } else if !live.contains(&path)
                && (crate::storage::is_segment(&path) || crate::pack::is_pack(&path))
            {
                retired.insert(path, vec![]);
            }
        }
        // Uploads that an earlier checkpoint has replaced. The name of a file
        // is its checksum.
        let obsolete = disk.read::<Vec<String>>("obsolete")?.unwrap_or_default();
        for name in obsolete {
            let path = disk.tables().join(&name);
            let hash = name.strip_suffix(".parquet").unwrap_or_default();
            if crate::pack::is_hash(hash)
                && !live.contains(&path)
                && !retired.contains_key(&path)
                && path.is_file()
                && crate::storage::digest(&path).is_ok_and(|found| found == hash)
            {
                retired.insert(path, vec![]);
            }
        }
        Ok(Arc::new(Self {
            work: Default::default(),
            slices: Default::default(),
            compacted: Default::default(),
            disk,
            state: ArcSwap::new(state),
            header: Mutex::new(Header {
                meta,
                current,
                retired,
            }),
            serial: tokio::sync::Mutex::new(()),
            installed: AtomicU64::new(0),
            compaction_requested: AtomicU64::new(0),
            compaction_published: AtomicU64::new(0),
            incoming: Mutex::new(HashSet::new()),
            checked: Default::default(),
            checkpoint: AtomicU64::new(height),
            points: AtomicU64::new(0),
            transfer_bytes: AtomicU64::new(0),
            transfer_total: AtomicU64::new(0),
            transfer_index: AtomicU64::new(0),
        }))
    }
    pub fn current(&self) -> Option<Package> {
        self.header.lock().current.clone()
    }
    pub fn pin_incoming(&self, pins: HashSet<PathBuf>) {
        let mut header = self.header.lock();
        for path in &pins {
            header.retired.entry(path.clone()).or_default();
        }
        *self.incoming.lock() = pins;
    }
    pub fn meta(&self) -> Meta {
        self.header.lock().meta.clone()
    }
    fn publish(&self, p: Package, install: bool, flushed: u64) -> io::Result<()> {
        p.manifest.check(&self.disk)?;
        if self.disk.fault.get().is_some() {
            return Err(err("refusing new checkpoint on damaged storage"));
        }
        for file in p.state.files() {
            file.protect(&self.disk.fault);
        }
        let height = p.state.index;
        if height < self.checkpoint.load(Ordering::Acquire) {
            return Err(err("stale checkpoint"));
        }
        // All referenced file data and footers have been synced. This single
        // immediate transaction is the durable generation switch.
        #[cfg(feature = "test-controls")]
        crate::faults::crash(crate::faults::MANIFEST);
        let live = p.state.files().map(|b| &b.path).collect::<HashSet<_>>();
        let obsolete = {
            let h = self.header.lock();
            let old = h.current.iter().flat_map(|old| old.state.files());
            let names = old.map(|b| &b.path).chain(h.retired.keys());
            let names = names.filter(|path| !live.contains(path));
            names
                .filter_map(|path| Some(path.file_name()?.to_str()?.to_owned()))
                .collect::<std::collections::BTreeSet<_>>()
        };
        let obsolete = obsolete.into_iter().collect::<Vec<_>>();
        self.disk.switch(&p.manifest, &obsolete)?;
        #[cfg(feature = "test-controls")]
        crate::faults::crash(crate::faults::PUBLISHED);
        let mut h = self.header.lock();
        if install {
            h.meta = p.manifest.meta.clone();
            self.state.store(p.state.clone());
        } else {
            let mut active = self.state.load_full();
            if active.index == height {
                active = p.state.clone()
            } else {
                Arc::make_mut(&mut active).adopt(&p.state, flushed)
            }
            self.state.store(active);
        }
        self.checkpoint.store(height, Ordering::Release);
        let state = p.state.clone();
        if let Some(old) = h.current.replace(p) {
            for b in old.state.files() {
                let refs = h.retired.entry(b.path.clone()).or_default();
                let reference = Arc::downgrade(b);
                if !refs.iter().any(|r| r.ptr_eq(&reference)) {
                    refs.push(reference)
                }
            }
        }
        drop(h);
        self.reclaim(&[&state]);
        Ok(())
    }
    /// Remove retired files without readers. The caller holds `serial`, so that
    /// no import brings back a file at the same time.
    fn reclaim(&self, states: &[&State]) {
        // Also keep files that only the next checkpoint will take.
        let waiting = self.slices.finished.lock().clone();
        let compacted = self.compacted.lock().clone();
        let live = states
            .iter()
            .flat_map(|s| s.files())
            .chain(waiting.iter().flat_map(|f| &f.done.slice.blocks))
            .map(|b| b.path.as_path())
            .chain(compacted.iter().map(|d| d.path()))
            .collect::<HashSet<_>>();
        let mut retired = std::mem::take(&mut self.header.lock().retired);
        // Keep a reader's file alive through its final row selection. Never
        // remove an active file if a later identical checkpoint reuses its hash.
        let incoming = self.incoming.lock();
        retired.retain(|path, refs| {
            refs.retain(|r| r.strong_count() > 0);
            if !refs.is_empty() || incoming.contains(path) {
                return true;
            }
            if live.contains(path.as_path()) {
                return false;
            }
            matches!(std::fs::remove_file(path),Err(e) if e.kind()!=io::ErrorKind::NotFound)
        });
        drop(incoming);
        self.header.lock().retired.extend(retired);
    }
    /// Remove retired files whose last reader has finished since the last
    /// checkpoint. An idle node would otherwise keep them.
    pub(crate) fn reclaim_idle(&self) {
        let (ready, current) = {
            let h = self.header.lock();
            let mut refs = h.retired.values();
            let ready = refs.any(|refs| refs.iter().all(|r| r.strong_count() == 0));
            (ready, h.current.clone())
        };
        let Some(current) = current.filter(|_| ready) else {
            return;
        };
        self.reclaim(&[&current.state, &self.state.load_full()]);
    }
    /// How many of these files still wait for their last reader.
    pub(crate) fn awaiting(&self, paths: &[PathBuf]) -> usize {
        let h = self.header.lock();
        paths.iter().filter(|p| h.retired.contains_key(*p)).count()
    }
    /// Let the next clean-up remove a file unless a checkpoint uses it by then.
    pub(crate) fn discard(&self, path: &std::path::Path) {
        let mut h = self.header.lock();
        h.retired.entry(path.to_owned()).or_default();
    }
    pub async fn build(self: &Arc<Self>, force_compact: bool) -> io::Result<Package> {
        let guard = self.serial.lock().await;
        let request = self.compaction_requested.load(Ordering::Acquire);
        let (meta, pinned) = {
            let h = self.header.lock();
            (h.meta.clone(), self.state.load_full())
        };
        let dir = self.disk.tables();
        let workers = pinned.setting(self.disk.id, "COMPACTION_WORKERS", 1) as usize;
        let compact = request > self.compaction_published.load(Ordering::Acquire) || force_compact;
        let _task = if compact {
            self.work.compaction.start()
        } else {
            self.work.checkpoint.start()
        };
        let flushed = pinned.pending_bytes;
        let cluster = self.disk.cluster.clone();
        // Background work has written these slices. Those that no longer fit
        // are left to the next clean-up of retired files.
        let finished = self.slices.finished.lock().clone();
        let taken = finished.clone();
        let compacted = self.compacted.lock().clone();
        let replaced = compacted.clone();
        let store = self.clone();
        let p = tokio::task::spawn_blocking(move || -> io::Result<Package> {
            let mut pinned = pinned;
            for f in &finished {
                let state = Arc::make_mut(&mut pinned);
                if !f.valid(&store) || !state.swap(f) {
                    // Remove its files with the next checkpoint.
                    store.slices.finished.lock().retain(|o| !Arc::ptr_eq(o, f));
                    for block in &f.done.slice.blocks {
                        store.discard(&block.path);
                    }
                }
            }
            for done in &compacted {
                let state = Arc::make_mut(&mut pinned);
                if !done.valid(&store) || !state.compact(done) {
                    // Its files have changed since. They stay as they are.
                    store.compacted.lock().retain(|o| !Arc::ptr_eq(o, done));
                    store.discard(done.path());
                    done.settle(false);
                }
            }
            let (persisted, image) = pinned
                .checkpoint_with_workers(&dir, compact, workers)
                .map_err(err)?;
            let manifest = Manifest {
                format: FORMAT,
                id: uuid::Uuid::new_v4().simple().to_string(),
                cluster,
                meta,
                image,
            };
            Ok(Package {
                state: Arc::new(persisted),
                manifest: Arc::new(manifest),
            })
        })
        .await
        .map_err(err)??;
        let store = self.clone();
        let snapshot = p.clone();
        tokio::task::spawn_blocking(move || store.publish(snapshot, false, flushed))
            .await
            .map_err(err)??;
        self.slices
            .finished
            .lock()
            .retain(|f| !taken.iter().any(|t| Arc::ptr_eq(f, t)));
        self.compacted.lock().retain(|d| {
            let published = replaced.iter().any(|r| Arc::ptr_eq(d, r));
            if published {
                d.settle(true);
            }
            !published
        });
        self.compaction_published.store(request, Ordering::Release);
        drop(guard);
        Ok(p)
    }
}

#[derive(Clone)]
pub struct Machine(pub Arc<Store>);
impl RaftSnapshotBuilder<Types> for Machine {
    type SnapshotData = Package;
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, Package>> {
        Ok(self.0.build(false).await?.snapshot())
    }
}
impl RaftStateMachine<Types> for Machine {
    type SnapshotData = Package;
    type SnapshotBuilder = Self;
    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, Membership)> {
        let meta = self.0.meta();
        Ok((meta.last_log_id, meta.last_membership))
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (mut entry, responder) = next?;
            let mut _guard = None;
            if let EntryPayload::Normal(cmd) = &mut entry.payload {
                for change in &mut cmd.changes {
                    if let crate::engine::Change::Bulk(b) = change {
                        if _guard.is_none() {
                            _guard = Some(self.0.serial.lock().await);
                        }
                        let disk = self.0.disk.clone();
                        let data = b.data.clone();
                        let segment = b.meta.segment.clone();
                        b.block = Some(
                            tokio::task::spawn_blocking(move || {
                                use std::io::Write;
                                let dir = disk.tables();
                                let mut tmp = crate::storage::stage(&dir)?;
                                tmp.write_all(&data)?;
                                let path = segment.publish(tmp, &dir).map_err(err)?;
                                let block = crate::storage::Block::verified_block(path, segment)
                                    .map_err(err)?;
                                block.protect(&disk.fault);
                                Ok::<_, io::Error>(block)
                            })
                            .await
                            .map_err(err)??,
                        );
                        // A repeated upload that is already in a pack leaves
                        // this file without a use.
                        if let Some(block) = &b.block {
                            let mut h = self.0.header.lock();
                            let refs = h.retired.entry(block.path.clone()).or_default();
                            refs.push(Arc::downgrade(block));
                        }
                    }
                }
            }
            let id = entry.log_id;
            let store = self.0.clone();
            let journal = store.disk.active.is_some();
            let sliced = store.state.load().has_slices();
            let apply = move || {
                let mut h = store.header.lock();
                if let Some(last) = h.meta.last_log_id
                    && last.index + 1 != id.index
                {
                    return Err(err("noncontiguous state machine application"));
                }
                let mut state = store.state.load_full();
                let next = Arc::make_mut(&mut state);
                let mut result = Ok(Applied {
                    index: id.index,
                    ..Default::default()
                });
                match entry.payload {
                    EntryPayload::Blank => next.index = id.index,
                    EntryPayload::Membership(m) => {
                        h.meta.last_membership = Membership::new(Some(id), m);
                        next.index = id.index
                    }
                    EntryPayload::Normal(cmd) => {
                        let rejected =
                            matches!(cmd.changes.as_slice(), [crate::engine::Change::Reject(_)]);
                        result = next.apply(&cmd, id.index);
                        // A read failure while merging a persisted point or
                        // verifying an ACK must never become a skipped batch.
                        // Keep the WAL and stop before advancing the checkpoint.
                        if let Err(e) = &result
                            && !rejected
                            && (e.code == "58030" || journal && e.code == "XX000")
                        {
                            store.disk.fault.get_or_init(|| e.to_string());
                            return Err(err(e));
                        }
                        if let Ok(ref applied) = result
                            && applied.index == id.index
                        {
                            store.points.fetch_add(applied.affected, Ordering::Relaxed);
                        }
                    }
                }
                h.meta.last_log_id = Some(id);
                store.state.store(state);
                Ok(result)
            };
            let response = if journal || sliced {
                // Active-active merges and changes of rows outside the memory
                // index may read existing Parquet pages. The
                // state-machine sequencer still publishes exactly one frame.
                tokio::task::spawn_blocking(apply).await.map_err(err)??
            } else {
                apply()?
            };
            if let Some(r) = responder {
                r.send(response)
            }
        }
        Ok(())
    }
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn install_snapshot(&mut self, meta: &Meta, snapshot: Package) -> io::Result<()> {
        if meta != &snapshot.manifest.meta {
            return Err(err("snapshot metadata mismatch"));
        }
        let _guard = self.0.serial.lock().await;
        if snapshot.state.index < self.0.state.load().index {
            return Err(err("stale snapshot install"));
        }
        let s = self.0.clone();
        s.installed.fetch_add(1, Ordering::AcqRel);
        tokio::task::spawn_blocking(move || s.publish(snapshot, true, 0))
            .await
            .map_err(err)?
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, Package>>> {
        Ok(self.0.current().map(Package::snapshot))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{config::Config, ingest};
    use StartupVerification::{Full, Quick};

    pub(crate) fn manifest(cluster: &str, image: Image) -> Manifest {
        Manifest {
            format: FORMAT,
            id: "test".into(),
            cluster: cluster.into(),
            meta: Default::default(),
            image,
        }
    }
    struct Lab {
        _dir: tempfile::TempDir,
        config: Config,
    }
    impl Lab {
        /// A checkpoint with one published table file.
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("node.yaml");
            std::fs::write(&path, include_str!("../../examples/standalone.yaml")).unwrap();
            let config = Config::load(&path).unwrap();
            let disk = Disk::open(&config).unwrap();
            let mut state = State::initial("lab");
            let cmd = ingest::prepare(&state, "lab", "m,tag=a value=1 60", "s", 0).unwrap();
            state.apply(&cmd, 1).unwrap();
            let (_, image) = state.checkpoint(&disk.tables(), false).unwrap();
            let id = LogId::new(
                openraft::alias::CommittedLeaderIdOf::<Types> {
                    term: 1,
                    node_id: 1,
                },
                1,
            );
            let manifest = Manifest {
                format: FORMAT,
                id: "test".into(),
                cluster: disk.cluster.clone(),
                meta: Meta {
                    last_log_id: Some(id),
                    ..Default::default()
                },
                image,
            };
            disk.write("checkpoint", &manifest).unwrap();
            Self { _dir: dir, config }
        }
        fn open(&self, mode: StartupVerification) -> io::Result<Arc<Store>> {
            Store::open(Disk::open(&self.config)?, "lab", mode, &Startup::default())
        }
        fn file(&self) -> PathBuf {
            let mut files = std::fs::read_dir(self.config.data_dir.join("tables")).unwrap();
            let path = files.next().unwrap().unwrap().path();
            assert!(files.next().is_none());
            path
        }
        /// Change the writer name in the footer. The file keeps its size and
        /// stays readable, so only its checksum shows the damage.
        fn damage(&self) {
            let mut data = std::fs::read(self.file()).unwrap();
            let name = b"parquet-rs";
            let at = data.windows(name.len()).rposition(|w| w == name).unwrap();
            data[at] ^= 1;
            std::fs::write(self.file(), data).unwrap();
        }
    }
    fn block(store: &Store) -> Arc<Block> {
        store.state.load().files().next().unwrap().clone()
    }

    #[test]
    fn full_start_rejects_a_damaged_file() {
        let lab = Lab::new();
        assert!(!block(&lab.open(Full).unwrap()).deferred());
        lab.damage();
        let e = lab.open(Full).err().unwrap().to_string();
        assert!(e.contains("failed integrity check"), "{e}");
    }

    #[test]
    fn quick_start_leaves_checksums_to_the_sweep() {
        let lab = Lab::new();
        let store = lab.open(Quick).unwrap();
        assert!(block(&store).deferred());
        block(&store).scrub().unwrap();
        assert!(!block(&store).deferred());
        drop(store);

        lab.damage();
        let store = lab.open(Quick).unwrap();
        assert!(store.disk.fault.get().is_none());
        assert!(block(&store).scrub().is_err());
        assert!(store.disk.fault.get().is_some());
    }

    /// Merging a damaged file would store its values under a new, valid checksum.
    #[test]
    fn compaction_verifies_deferred_files_first() {
        let lab = Lab::new();
        let store = lab.open(Quick).unwrap();
        let old = block(&store);
        store
            .state
            .load()
            .checkpoint(&store.disk.tables(), true)
            .unwrap();
        assert!(!old.deferred());
        drop(store);

        lab.damage();
        let store = lab.open(Quick).unwrap();
        let e = store
            .state
            .load()
            .checkpoint(&store.disk.tables(), true)
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("checksum mismatch"), "{e}");
        assert!(store.disk.fault.get().is_some());
    }

    #[test]
    fn quick_start_rejects_missing_and_resized_files() {
        let lab = Lab::new();
        let data = std::fs::read(lab.file()).unwrap();
        std::fs::write(lab.file(), &data[..data.len() - 1]).unwrap();
        let e = lab.open(Quick).err().unwrap().to_string();
        assert!(e.contains("bytes instead of"), "{e}");
        std::fs::remove_file(lab.file()).unwrap();
        let e = lab.open(Quick).err().unwrap().to_string();
        assert!(e.contains("is not readable"), "{e}");
    }
}
