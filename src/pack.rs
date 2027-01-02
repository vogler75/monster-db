//! Containers of complete bulk uploads. A pack only saves files, every upload in
//! it keeps its bytes, checksum, sealed interval and version. Only this node
//! knows its packs. Peers and backups receive the original uploads.
use crate::{
    error::{Error, Result},
    storage::{Segment, digest, hex, stage, sync_dir},
};
use bytes::Bytes;
use parking_lot::Mutex;
use parquet::{
    errors::ParquetError,
    file::reader::{ChunkReader, Length},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, BufReader, Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, Weak},
};

pub(crate) const MAGIC: &[u8; 8] = b"MDBBULK1";
/// Largest pack, including its header.
pub(crate) const MAX_BYTES: u64 = 64 << 20;
pub(crate) const MAX_MEMBERS: usize = 128;
const CHUNK: usize = 128 << 10;

pub(crate) fn is_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit())
}

#[derive(Debug)]
pub struct Pack {
    pub hash: String,
    pub size: u64,
    /// Readers of neighbouring uploads share one handle while it is in use.
    open: Mutex<Weak<File>>,
}
impl Pack {
    pub fn new(hash: String, size: u64) -> Arc<Self> {
        Arc::new(Self {
            hash,
            size,
            open: Default::default(),
        })
    }
    pub fn file_name(&self) -> String {
        format!("{}.mdbbulk", self.hash)
    }
    fn open(&self, path: &Path) -> io::Result<Arc<File>> {
        let mut open = self.open.lock();
        if let Some(file) = open.upgrade() {
            return Ok(file);
        }
        let file = Arc::new(File::open(path)?);
        *open = Arc::downgrade(&file);
        Ok(file)
    }
}
/// Where the bytes of an upload start within a pack.
#[derive(Clone, Debug)]
pub struct Place {
    pub pack: Arc<Pack>,
    pub offset: u64,
}

/// A bounded range of an open file, or all of it. Reads never move a shared
/// cursor, so any number of them can use the same handle.
#[derive(Clone, Debug)]
pub struct Piece {
    file: Arc<File>,
    start: u64,
    len: u64,
}
impl Piece {
    pub fn whole(file: File) -> io::Result<Self> {
        let len = file.metadata()?.len();
        Ok(Self {
            file: Arc::new(file),
            start: 0,
            len,
        })
    }
    /// Open the stored bytes of a segment after checking the size of its file.
    pub fn open(path: &Path, segment: &Segment) -> Result<Self> {
        let Some(place) = &segment.place else {
            let file = Self::whole(File::open(path).map_err(Error::internal)?);
            let file = file.map_err(Error::internal)?;
            if file.len != segment.size {
                return Err(Error::internal("segment length changed"));
            }
            return Ok(file);
        };
        let file = place.pack.open(path).map_err(Error::internal)?;
        let found = file.metadata().map_err(Error::internal)?.len();
        let end = place.offset.checked_add(segment.size);
        if found != place.pack.size
            || place.offset < MAGIC.len() as u64
            || end.is_none_or(|end| end > found)
        {
            return Err(Error::internal("pack length changed"));
        }
        Ok(Self {
            file,
            start: place.offset,
            len: segment.size,
        })
    }
    pub fn size(&self) -> u64 {
        self.len
    }
    pub fn modified(&self) -> Option<std::time::SystemTime> {
        self.file.metadata().ok()?.modified().ok()
    }
    fn read_at(&self, buf: &mut [u8], at: u64) -> io::Result<usize> {
        let left = self.len.saturating_sub(at);
        let n = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        let buf = &mut buf[..n];
        #[cfg(unix)]
        return std::os::unix::fs::FileExt::read_at(&*self.file, buf, self.start + at);
        #[cfg(windows)]
        return std::os::windows::fs::FileExt::seek_read(&*self.file, buf, self.start + at);
    }
    pub fn reader(&self, at: u64) -> PieceReader {
        PieceReader {
            piece: self.clone(),
            at,
        }
    }
    /// SHA-256 of these bytes only.
    pub fn digest(&self) -> Result<String> {
        let mut hash = Sha256::new();
        let mut buf = vec![0; CHUNK];
        let mut src = self.reader(0);
        loop {
            let n = src.read(&mut buf).map_err(Error::internal)?;
            if n == 0 {
                return Ok(hex(&hash.finalize()));
            }
            hash.update(&buf[..n]);
        }
    }
    /// Exactly these bytes. Fails instead of ending early.
    pub fn stream(self, chunk: usize) -> impl futures::Stream<Item = io::Result<Bytes>> + Send {
        async_stream::try_stream! {
            let mut at = 0;
            while at < self.len {
                let piece = self.clone();
                let bytes = tokio::task::spawn_blocking(move || {
                    let mut buf = vec![0; chunk];
                    let n = piece.read_at(&mut buf, at)?;
                    buf.truncate(n);
                    Ok::<_, io::Error>(buf)
                })
                .await
                .map_err(io::Error::other)??;
                if bytes.is_empty() {
                    Err(io::Error::from(io::ErrorKind::UnexpectedEof))?;
                }
                at += bytes.len() as u64;
                yield Bytes::from(bytes);
            }
        }
    }
}
pub struct PieceReader {
    piece: Piece,
    at: u64,
}
impl Read for PieceReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.piece.read_at(buf, self.at)?;
        self.at += n as u64;
        Ok(n)
    }
}
impl Length for Piece {
    fn len(&self) -> u64 {
        self.len
    }
}
impl ChunkReader for Piece {
    type T = BufReader<PieceReader>;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(BufReader::new(self.reader(start)))
    }
    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let end = start.checked_add(length as u64);
        if end.is_none_or(|end| end > self.len) {
            return Err(ParquetError::EOF(format!(
                "expected {length} bytes at {start} of {}",
                self.len
            )));
        }
        let mut buf = vec![0; length];
        self.reader(start).read_exact(&mut buf)?;
        Ok(buf.into())
    }
}

/// Whether this is an undamaged pack of this node. Only used for files that no
/// checkpoint references.
pub(crate) fn is_pack(path: &Path) -> bool {
    let stem = path.file_stem().and_then(|s| s.to_str());
    let mut magic = [0; 8];
    path.extension().is_some_and(|e| e == "mdbbulk")
        && File::open(path)
            .and_then(|mut f| f.read_exact(&mut magic))
            .is_ok()
        && &magic == MAGIC
        && stem.is_some_and(|s| is_hash(s) && digest(path).is_ok_and(|hash| hash == s))
}

/// Copy uploads into one new pack. Each one is checked against its own checksum.
/// Returns the path and the uploads at their new places.
pub(crate) fn write(
    dir: &Path,
    members: &[(Segment, Piece)],
    step: &dyn Fn(u64) -> Result<()>,
) -> Result<(PathBuf, Vec<Segment>)> {
    let failed = |e: io::Error| Error::new("58030", format!("cannot write a pack: {e}"));
    let mut tmp = stage(dir).map_err(failed)?;
    let mut whole = Sha256::new();
    tmp.write_all(MAGIC).map_err(failed)?;
    whole.update(MAGIC);
    let mut size = MAGIC.len() as u64;
    let mut offsets = Vec::with_capacity(members.len());
    let mut buf = vec![0; CHUNK];
    for (segment, piece) in members {
        let mut hash = Sha256::new();
        let mut src = piece.reader(0);
        offsets.push(size);
        loop {
            let n = src.read(&mut buf).map_err(Error::internal)?;
            if n == 0 {
                break;
            }
            tmp.write_all(&buf[..n]).map_err(failed)?;
            hash.update(&buf[..n]);
            whole.update(&buf[..n]);
            size += n as u64;
            step(n as u64)?;
        }
        if hex(&hash.finalize()) != segment.hash {
            return Err(Error::internal("segment checksum mismatch"));
        }
    }
    let pack = Pack::new(hex(&whole.finalize()), size);
    tmp.as_file().sync_all().map_err(failed)?;
    if digest(tmp.path())? != pack.hash {
        return Err(Error::internal("invalid pack data"));
    }
    let path = dir.join(pack.file_name());
    if path.exists() {
        // An earlier attempt has written the same bytes.
        if digest(&path)? != pack.hash {
            return Err(Error::internal("damaged pack with the same name"));
        }
    } else {
        tmp.persist(&path)
            .map_err(|e| failed(e.error))?
            .sync_all()
            .map_err(failed)?;
        sync_dir(dir)?;
        #[cfg(feature = "test-controls")]
        crate::scan_stats::published();
    }
    let placed = members.iter().zip(offsets).map(|((segment, _), offset)| {
        let place = Place {
            pack: pack.clone(),
            offset,
        };
        Segment {
            place: Some(place),
            ..segment.clone()
        }
    });
    Ok((path, placed.collect()))
}

/// Local part of a checkpoint that says which uploads are in packs.
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Map {
    /// Digest and size of each pack.
    packs: Vec<(String, u64)>,
    members: Vec<Member>,
}
#[derive(Serialize, Deserialize)]
struct Member {
    table: String,
    start: i64,
    hash: String,
    pack: u32,
    offset: u64,
    length: u64,
}
impl Map {
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }
    /// The uploads of one image that are in packs.
    pub fn of(image: &crate::engine::Image) -> Self {
        let mut out = Self::default();
        let mut known = HashMap::new();
        for table in image.databases.iter().flat_map(|d| &d.tables) {
            for run in &table.runs {
                let Some(place) = &run.segment.place else {
                    continue;
                };
                let pack = *known.entry(place.pack.hash.clone()).or_insert_with(|| {
                    out.packs.push((place.pack.hash.clone(), place.pack.size));
                    out.packs.len() as u32 - 1
                });
                out.members.push(Member {
                    table: table.schema.id.clone(),
                    start: run.start,
                    hash: run.segment.hash.clone(),
                    pack,
                    offset: place.offset,
                    length: run.segment.size,
                });
            }
        }
        out
    }
    /// Tell the uploads of an image their places. Every entry must match one.
    pub fn apply(self, image: &mut crate::engine::Image) -> Result<()> {
        let bad = || Error::internal("invalid pack map in checkpoint");
        if self
            .packs
            .iter()
            .any(|(hash, size)| !is_hash(hash) || *size < MAGIC.len() as u64)
        {
            return Err(bad());
        }
        let mut ranges = vec![vec![]; self.packs.len()];
        let packs = self.packs.into_iter().map(|(h, s)| Pack::new(h, s));
        let packs = packs.collect::<Vec<_>>();
        let mut places = HashMap::new();
        for m in self.members {
            let index = m.pack as usize;
            let pack = packs.get(index).ok_or_else(bad)?;
            let end = m.offset.checked_add(m.length).ok_or_else(bad)?;
            if m.offset < MAGIC.len() as u64 || end > pack.size {
                return Err(bad());
            }
            ranges[index].push((m.offset, end));
            let place = Place {
                pack: pack.clone(),
                offset: m.offset,
            };
            let key = (m.table, m.start, m.hash);
            if places.insert(key, (place, m.length)).is_some() {
                return Err(bad());
            }
        }
        for ranges in &mut ranges {
            ranges.sort_unstable();
            if ranges.windows(2).any(|w| w[0].1 > w[1].0) {
                return Err(bad());
            }
        }
        for table in image.databases.iter_mut().flat_map(|d| &mut d.tables) {
            for run in &mut table.runs {
                let key = (table.schema.id.clone(), run.start, run.segment.hash.clone());
                if let Some((place, length)) = places.remove(&key) {
                    if length != run.segment.size {
                        return Err(bad());
                    }
                    run.segment.place = Some(place);
                }
            }
        }
        if !places.is_empty() {
            return Err(bad());
        }
        Ok(())
    }
}
