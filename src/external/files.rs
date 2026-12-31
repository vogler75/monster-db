//! Only these workers touch the mount, including canonicalization, metadata,
//! reads and close. A stuck OS call must not occupy Raft's blocking pool.
use super::{Definition, Identity, reader};
use crate::{
    config::Config,
    error::{Error, Result},
};
use futures::{Stream, TryStreamExt};
use parking_lot::Mutex;
use parquet::{arrow::arrow_reader::ArrowReaderMetadata, file::metadata::ParquetMetaDataReader};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::{Semaphore, mpsc};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FOOTER: usize = 64 << 20;
const CACHE_BYTES: usize = 64 << 20;
const WORKERS: usize = 8;

#[derive(Debug)]
struct Roots {
    root: PathBuf,
    data: PathBuf,
    exports: PathBuf,
}

#[derive(Debug)]
pub(crate) struct Files {
    node: u64,
    roots: Option<Roots>,
    slots: Arc<Semaphore>,
    cache: Mutex<VecDeque<Cached>>,
}

impl Default for Files {
    fn default() -> Self {
        Self {
            node: 0,
            roots: None,
            slots: Arc::new(Semaphore::new(WORKERS)),
            cache: Default::default(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Stamp {
    path: PathBuf,
    len: u64,
    modified: SystemTime,
    // Recognize an atomic replacement even when it preserves the modification time.
    file_id: (u64, u64),
    changed: i128,
}

#[derive(Debug)]
struct Cached {
    stamp: Stamp,
    identity: Identity,
    metadata: ArrowReaderMetadata,
    bytes: usize,
}

pub(super) struct Open {
    pub file: File,
    pub identity: Identity,
    pub metadata: ArrowReaderMetadata,
}

fn normalized(path: &Path) -> Result<PathBuf> {
    let path = std::path::absolute(path).map_err(Error::internal)?;
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => (),
            _ => out.push(part),
        }
    }
    #[cfg(windows)]
    let out = PathBuf::from(out.to_string_lossy().to_lowercase());
    Ok(out)
}

pub(crate) fn check_roots(root: &Path, data: &Path, exports: &Path) -> Result<()> {
    let root = normalized(root)?;
    for dir in [data, exports] {
        let dir = normalized(dir)?;
        if root.starts_with(&dir) || dir.starts_with(&root) {
            return Err(Error::invalid(
                "storage.external_dir must be separate from data_dir and export_dir",
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_location(location: &str) -> Result<()> {
    if location.len() > 4096
        || location.contains(['\\', ':'])
        || location.chars().any(char::is_control)
        || location
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == ".." || p.ends_with(['.', ' ']))
    {
        return Err(Error::invalid(
            "LOCATION must be a relative file path below storage.external_dir using / without . or ..",
        ));
    }
    Ok(())
}

// The export directory may not have been created yet. Resolve existing ancestors.
fn resolve(dir: &Path) -> Result<PathBuf> {
    let dir = std::path::absolute(dir).map_err(|_| missing())?;
    let mut base = dir.as_path();
    loop {
        match base.canonicalize() {
            Ok(p) => return Ok(p.join(dir.strip_prefix(base).map_err(|_| missing())?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                base = base.parent().ok_or_else(missing)?
            }
            Err(_) => return Err(missing()),
        }
    }
}

fn missing() -> Error {
    Error::new(
        "58P01",
        "external file missing or inaccessible below storage.external_dir",
    )
}

fn mismatch() -> Error {
    Error::new("55000", "external file differs from its catalog definition")
}

impl Roots {
    fn open(&self, location: &str) -> Result<(File, Option<Stamp>, u64)> {
        let root = self.root.canonicalize().map_err(|_| missing())?;
        check_roots(&root, &resolve(&self.data)?, &resolve(&self.exports)?)?;
        let path = root.join(location).canonicalize().map_err(|_| missing())?;
        if !path.starts_with(&root) || !path.is_file() {
            return Err(missing());
        }
        let file = File::open(&path).map_err(|_| missing())?;
        let meta = file.metadata().map_err(|_| missing())?;
        if !meta.is_file() {
            return Err(missing());
        }
        let stamp = verify_handle(&file, &meta, path)?;
        Ok((file, stamp, meta.len()))
    }
}

// Verify the opened object, too. A link can change between canonicalize and open.
#[cfg(windows)]
fn verify_handle(file: &File, meta: &fs::Metadata, path: PathBuf) -> Result<Option<Stamp>> {
    use std::{
        ffi::OsString,
        os::windows::{ffi::OsStringExt, io::AsRawHandle},
    };
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_BASIC_INFO, FileBasicInfo, GetFileInformationByHandle,
        GetFileInformationByHandleEx, GetFinalPathNameByHandleW,
    };
    let handle = file.as_raw_handle();
    let mut buf = vec![0u16; 32768];
    // SAFETY: the File owns a live handle and buf has the given capacity in wide characters.
    let len = unsafe { GetFinalPathNameByHandleW(handle, buf.as_mut_ptr(), buf.len() as u32, 0) }
        as usize;
    if len == 0 || len >= buf.len() || OsString::from_wide(&buf[..len]) != path.as_os_str() {
        return Err(missing());
    }
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    let mut basic = FILE_BASIC_INFO::default();
    // SAFETY: both buffers are initialized structures of the requested type and size.
    let ok = unsafe {
        GetFileInformationByHandle(handle, &mut info) != 0
            && GetFileInformationByHandleEx(
                handle,
                FileBasicInfo,
                (&mut basic as *mut FILE_BASIC_INFO).cast(),
                size_of::<FILE_BASIC_INFO>() as u32,
            ) != 0
    };
    let id = (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow);
    Ok(meta
        .modified()
        .ok()
        .filter(|_| ok && id != 0 && basic.ChangeTime != 0)
        .map(|modified| Stamp {
            path,
            len: meta.len(),
            modified,
            file_id: (info.dwVolumeSerialNumber.into(), id),
            changed: basic.ChangeTime.into(),
        }))
}

#[cfg(unix)]
fn verify_handle(file: &File, meta: &fs::Metadata, path: PathBuf) -> Result<Option<Stamp>> {
    use std::os::unix::fs::MetadataExt;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        if fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).map_err(|_| missing())?
            != path
        {
            return Err(missing());
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let actual = file.metadata().map_err(|_| missing())?;
        let current = fs::metadata(&path).map_err(|_| missing())?;
        if path.canonicalize().map_err(|_| missing())? != path
            || (actual.dev(), actual.ino()) != (current.dev(), current.ino())
        {
            return Err(missing());
        }
    }
    Ok(meta.modified().ok().map(|modified| Stamp {
        path,
        len: meta.len(),
        modified,
        file_id: (meta.dev(), meta.ino()),
        changed: i128::from(meta.ctime()) * 1_000_000_000 + i128::from(meta.ctime_nsec()),
    }))
}

fn footer(file: &mut File, bytes: u64) -> Result<(Identity, Vec<u8>)> {
    let invalid = || Error::invalid("invalid or unsupported Parquet footer");
    let mut header = [0; 4];
    let mut trailer = [0; 8];
    file.read_exact(&mut header).map_err(|_| invalid())?;
    file.seek(SeekFrom::End(-8)).map_err(|_| invalid())?;
    file.read_exact(&mut trailer).map_err(|_| invalid())?;
    let len = u32::from_le_bytes(trailer[..4].try_into().unwrap()) as usize;
    if header != *b"PAR1" || trailer[4..] != *b"PAR1" || bytes < len as u64 + 12 {
        return Err(invalid());
    }
    if len > MAX_FOOTER {
        return Err(Error::limit("external Parquet footer exceeds 64 MiB"));
    }
    let mut buf = vec![0; len];
    file.seek(SeekFrom::End(-(len as i64) - 8))
        .map_err(|_| missing())?;
    file.read_exact(&mut buf).map_err(|_| missing())?;
    Ok((
        Identity {
            bytes,
            footer: Sha256::digest(&buf).into(),
        },
        buf,
    ))
}

impl Files {
    pub(crate) fn new(cfg: &Config) -> Arc<Self> {
        Arc::new(Self {
            node: cfg.node_id,
            roots: cfg.external_dir.as_ref().map(|root| Roots {
                root: root.clone(),
                data: cfg.data_dir.clone(),
                exports: cfg.exports(),
            }),
            ..Self::default()
        })
    }

    fn open(&self, location: &str, expected: Option<&Identity>) -> Result<Open> {
        let roots = self
            .roots
            .as_ref()
            .ok_or_else(|| Error::new("55000", "storage.external_dir is not configured"))?;
        validate_location(location)?;
        #[cfg(feature = "test-controls")]
        if let Ok(delay) = std::env::var("MDB_EXTERNAL_DELAY_MS")
            && let Ok(ms) = delay.parse()
        {
            std::thread::sleep(Duration::from_millis(ms));
        }
        let (mut file, stamp, bytes) = roots.open(location)?;
        if expected.is_some_and(|id| id.bytes != bytes) {
            return Err(mismatch());
        }
        if let Some(stamp) = &stamp
            && let Some(hit) = self.cache.lock().iter().find(|e| &e.stamp == stamp)
        {
            if expected.is_some_and(|id| *id != hit.identity) {
                return Err(mismatch());
            }
            return Ok(Open {
                file,
                identity: hit.identity.clone(),
                metadata: hit.metadata.clone(),
            });
        }
        let (identity, buf) = footer(&mut file, bytes).map_err(|e| {
            if expected.is_some() && e.code == "22023" {
                mismatch()
            } else {
                e
            }
        })?;
        if expected.is_some_and(|id| *id != identity) {
            return Err(mismatch());
        }
        let parsed = ParquetMetaDataReader::decode_metadata(&buf)
            .map_err(|e| Error::invalid(format!("invalid Parquet metadata: {e}")))?;
        let bytes = parsed.memory_size();
        let metadata = ArrowReaderMetadata::try_new(Arc::new(parsed), Default::default())
            .map_err(|e| Error::invalid(format!("unsupported Parquet schema: {e}")))?;
        if let Some(stamp) = stamp
            && bytes <= CACHE_BYTES
        {
            let mut cache = self.cache.lock();
            cache.retain(|e| e.stamp.path != stamp.path);
            let mut total = cache.iter().map(|e| e.bytes).sum::<usize>() + bytes;
            while total > CACHE_BYTES || cache.len() >= 128 {
                total -= cache.pop_front().unwrap().bytes;
            }
            cache.push_back(Cached {
                stamp,
                identity: identity.clone(),
                metadata: metadata.clone(),
                bytes,
            });
        }
        Ok(Open {
            file,
            identity,
            metadata,
        })
    }

    // The permit stays with the thread even after the caller times out. Do not
    // use spawn_blocking here: Tokio waits for such tasks at runtime shutdown.
    pub(super) fn read<
        T: Send + 'static,
        F: FnOnce(Open, &dyn Fn(T) -> bool) -> Result<()> + Send + 'static,
    >(
        self: &Arc<Self>,
        location: String,
        expected: Option<Identity>,
        run: F,
    ) -> impl Stream<Item = Result<T>> + Send + use<T, F> {
        let files = self.clone();
        async_stream::try_stream! {
            let context = format!("node {}, external file {location}", files.node);
            let permit = files.slots.clone().try_acquire_owned()
                .map_err(|_| Error::new("53300", "external file workers busy").context(&context))?;
            let (tx, mut rx) = mpsc::channel(2);
            std::thread::Builder::new().name("external-parquet".into()).spawn(move || {
                let _permit = permit;
                let result = files.open(&location, expected.as_ref()).and_then(|open| {
                    if tx.is_closed() { return Ok(()); }
                    run(open, &|item| tx.blocking_send(Ok(Some(item))).is_ok())
                });
                let _ = tx.blocking_send(result.map(|_| None));
            }).map_err(Error::internal)?;
            loop {
                let message = tokio::time::timeout(TIMEOUT, rx.recv()).await
                    .map_err(|_| Error::new("57014", format!("external file access timed out after {} seconds", TIMEOUT.as_secs())).context(&context))?
                    .ok_or_else(|| Error::internal("external file worker stopped").context(&context))?;
                let Some(item) = message.map_err(|e| e.context(&context))? else { break };
                yield item;
            }
        }
    }

    pub(crate) async fn define(
        self: &Arc<Self>,
        name: &str,
        location: &str,
    ) -> Result<Arc<Definition>> {
        let name = name.to_owned();
        let location = location.to_owned();
        let stream = self.read(location.clone(), None, move |open, send| {
            let definition = reader::describe(name, location, open)?;
            send(Arc::new(definition));
            Ok(())
        });
        futures::pin_mut!(stream);
        stream
            .try_next()
            .await?
            .ok_or_else(|| Error::internal("no external definition"))
    }

    pub(crate) async fn status(
        self: &Arc<Self>,
        location: String,
        identity: Identity,
    ) -> &'static str {
        if self.roots.is_none() {
            return "NOT_CONFIGURED";
        }
        let stream = self.read::<(), _>(location, Some(identity), |_, _| Ok(()));
        futures::pin_mut!(stream);
        match stream.try_next().await {
            Ok(_) => "AVAILABLE",
            Err(e) if e.code == "55000" => "MISMATCH",
            Err(_) => "MISSING",
        }
    }
}
