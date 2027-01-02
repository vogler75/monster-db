//! Streaming online export. A backup contains a data manifest and immutable
//! Parquet files. Votes, transport keys, server configuration, account records
//! and the original cluster membership are deliberately excluded.
use crate::{
    auth,
    config::Config,
    engine::Image,
    error::{Error, Result},
    pack::Piece,
    replication::{
        LogId, Membership, Meta, Types,
        log::{Disk, FORMAT, decode, encode},
        machine::Manifest,
    },
    server::App,
    sql::session::Backend,
    storage, value,
};
use anyhow::{Context, ensure};
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read},
    path::Path,
};

const MAGIC: &[u8; 8] = b"MDBPACK1";
const HEADER_LIMIT: u64 = 128 << 20;

#[derive(Clone, Serialize, Deserialize)]
struct Header {
    origin: String,
    default_database: String,
    created: i64,
    image: Image,
}
impl Header {
    fn files(&self) -> BTreeMap<&str, &storage::Segment> {
        self.image.files().map(|f| (f.hash.as_str(), f)).collect()
    }
    fn read(mut src: impl Read) -> anyhow::Result<Self> {
        let mut bytes = [0; 8];
        src.read_exact(&mut bytes)?;
        ensure!(&bytes == MAGIC, "unknown backup format");
        src.read_exact(&mut bytes)?;
        let len = u64::from_be_bytes(bytes);
        ensure!(len <= HEADER_LIMIT, "backup manifest too large");
        let mut payload = vec![0; len as usize];
        src.read_exact(&mut payload)?;
        let h: Self = decode(&payload)?;
        ensure!(
            h.image.index > 0 && h.image.index < u64::MAX,
            "invalid backup index"
        );
        ensure!(
            h.image
                .databases
                .iter()
                .any(|d| d.name == h.default_database),
            "default database missing"
        );
        Ok(h)
    }
}
pub async fn export(State(app): State<App>, headers: HeaderMap) -> Result<Response> {
    let n = &app.node;
    let actor = auth::authenticate(&n.config, &headers).await?;
    if !actor.cluster_admin() {
        return Err(Error::forbidden());
    }
    let permit = app
        .backups
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::new("53300", "another backup is running"))?;
    let at = n.read().await?.index;
    n.checkpoint(false).await?;
    let snapshot = n
        .store
        .current()
        .filter(|s| s.state.index >= at)
        .ok_or_else(|| Error::unavailable("no durable checkpoint at read index"))?;
    let mut image = snapshot.manifest.image.clone();
    if let Some(d) = &n.dual {
        image
            .dual
            .as_mut()
            .ok_or_else(|| Error::internal("writer metadata missing"))?
            .for_export(d.export_cut()?.as_ref())?;
        if d.peer_lost() {
            tracing::warn!(
                "exporting without the lost writer, its undelivered changes are missing"
            );
        }
    }
    // Request IDs belong to the old cluster and must not suppress a new client.
    image.receipts.clear();
    image.retry_pages = Default::default();
    image.settings.retain(|&node, _| node == 0);
    for db in &image.databases {
        for t in db.external.values() {
            tracing::warn!(database=%db.name, table=%t.schema.name, location=%t.location,
                "backup includes only the external table definition, back up this file separately");
        }
    }
    let meta = Header {
        origin: n.config.cluster_id.clone(),
        default_database: n.config.database.clone(),
        created: value::now(),
        image,
    };
    let encoded = encode(&meta).map_err(Error::internal)?;
    if encoded.len() as u64 > HEADER_LIMIT {
        return Err(Error::limit("backup manifest exceeds size limit"));
    }
    let mut header = Vec::with_capacity(16 + encoded.len());
    header.extend(MAGIC);
    header.extend((encoded.len() as u64).to_be_bytes());
    header.extend(encoded);
    let size = meta
        .files()
        .values()
        .try_fold(header.len() as u64, |acc, f| acc.checked_add(f.size))
        .ok_or_else(|| Error::limit("backup too large"))?;
    let index = meta.image.index;
    let dir = n.store.disk.tables();
    tracing::info!(actor=%actor.id,index,size,"starting backup");
    let places = snapshot
        .state
        .files()
        .filter_map(|b| Some((b.meta.hash.clone(), b.meta.place.clone()?)))
        .collect::<std::collections::HashMap<_, _>>();
    let stream = async_stream::try_stream! {
        let _slot=permit;
        let _snapshot=snapshot;
        yield Bytes::from(header);
        for f in meta.files().values(){
            // Write uploads from a pack like all others.
            let file=storage::Segment{place:places.get(&f.hash).cloned(),..(*f).clone()};
            let path=file.path(&dir).map_err(io::Error::other)?;
            let piece=Piece::open(&path,&file).map_err(io::Error::other)?;
            let mut chunks=std::pin::pin!(piece.stream(256*1024));
            while let Some(bytes)=chunks.try_next().await?{yield bytes}
        }
    };
    fn body(data: impl futures::Stream<Item = io::Result<Bytes>> + Send + 'static) -> Body {
        Body::from_stream(data)
    }
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
            (header::CONTENT_LENGTH, size.to_string()),
            (header::CACHE_CONTROL, "no-store".into()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"monsterdb-{index}.mdbpack\""),
            ),
        ],
        body(stream),
    )
        .into_response())
}
fn extract(h: &Header, src: &mut File, dir: &Path) -> anyhow::Result<()> {
    for segment in h.files().values() {
        let mut file = tempfile::Builder::new()
            .prefix("restore-")
            .tempfile_in(dir)?;
        let read = io::copy(&mut src.take(segment.size), &mut file)?;
        ensure!(read == segment.size, "incomplete Parquet segment");
        segment
            .publish(file, dir)
            .context("backup segment integrity check")?;
    }
    ensure!(src.read(&mut [0u8; 1])? == 0, "unexpected trailing bytes");
    let state = h.image.load(dir)?;
    for db in state.databases.values() {
        for table in db.tables.values() {
            let mut schema = (*table.schema).clone();
            schema.validate()?;
            ensure!(
                schema.primary == table.schema.primary,
                "inconsistent key metadata"
            )
        }
        for view in db.views.values().filter(|v| v.read_only) {
            db.check_view(view)?;
        }
        for view in db.sql_views.values() {
            db.check_sql_view(view)?;
        }
        for name in db.influx.values() {
            if let crate::influx::names::Target::Table(t) = &name.target {
                crate::influx::names::check_layout(&db.table(t)?.schema)?;
            }
        }
    }
    state.fingerprint().context("verify all logical values")?;
    Ok(())
}
pub fn verify(archive: &Path) -> anyhow::Result<()> {
    let mut src = File::open(archive)?;
    let h = Header::read(&mut src)?;
    let tmp = tempfile::tempdir()?;
    extract(&h, &mut src, tmp.path())?;
    let external = h
        .image
        .databases
        .iter()
        .flat_map(|db| {
            db.external.values().map(|t| {
                serde_json::json!({
                    "database":db.name, "table":t.schema.name, "location":t.location,
                    "bytes":t.identity.bytes, "footerSha256":storage::hex(&t.identity.footer)
                })
            })
        })
        .collect::<Vec<_>>();
    println!(
        "{}",
        serde_json::json!({"origin":h.origin,"created":value::timestamp(h.created),"index":h.image.index,
        "files":h.files().len(),"databases":h.image.databases.len(),"verified":true,"externalFiles":external})
    );
    Ok(())
}
pub fn restore(config: Config, archive: &Path) -> anyhow::Result<()> {
    config.validate()?;
    ensure!(
        config.node_id == 1 || config.dual(),
        "restore on node 1 of a fresh cluster"
    );
    let target = config.data_dir.clone();
    ensure!(
        !target.try_exists()?,
        "restore requires a new data directory"
    );
    let mut src = File::open(archive)?;
    let h = Header::read(&mut src)?;
    ensure!(
        h.origin != config.cluster_id,
        "choose an isolated cluster ID for restore"
    );
    ensure!(
        h.default_database == config.database,
        "configure the original default database {}",
        h.default_database
    );
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let stage = tempfile::Builder::new()
        .prefix(".mdb-restore-")
        .tempdir_in(parent)?;
    let mut staged = config.clone();
    staged.data_dir = stage.path().to_owned();
    {
        let disk = Disk::open(&staged)?;
        extract(&h, &mut src, &disk.tables())?;
        let mut nodes = config.initial()?;
        let mut image = h.image;
        if let Some(policy) = &disk.active {
            // The archive image includes every catalog ID, seal and segment digest.
            // Both restored writers start at the same origin-independent cut.
            let seed = storage::hex(&encode(&image)?[..32]);
            let mut j = if let Some(previous) = image.dual.take() {
                previous.seed(policy.clone(), seed)?
            } else {
                crate::active::Journal::new(policy.clone(), seed)
            };
            image.dual = Some(j.checkpoint(&disk.tables())?);
            nodes.retain(|id, _| *id == config.node_id);
        } else if let Some(history) = image.dual.take() {
            ensure!(
                history.delivered(),
                "cannot restore an undelivered active-active journal"
            );
        }
        let voters = if config.pair() {
            std::collections::BTreeSet::from([1])
        } else {
            nodes.keys().copied().collect()
        };
        let membership = openraft::Membership::new(vec![voters], nodes)?;
        // A new bootstrap snapshot at the source height keeps MVCC version
        // comparisons valid without importing any source votes or log entries.
        let id = LogId::new(
            openraft::alias::CommittedLeaderIdOf::<Types> {
                term: 0,
                node_id: config.node_id,
            },
            image.index,
        );
        let meta = Meta {
            last_log_id: Some(id),
            last_membership: Membership::new(Some(id), membership),
        };
        let m = Manifest {
            format: FORMAT,
            id: uuid::Uuid::new_v4().simple().to_string(),
            cluster: config.cluster_id.clone(),
            meta,
            image,
        };
        m.check(&disk)?;
        if config.pair() {
            disk.write("pair_fresh", &true)?;
        }
        disk.write("checkpoint", &m)?;
        disk.write("purged", &id)?;
        disk.write("committed", &Some(id))?;
    }
    storage::sync_dir(stage.path())?;
    ensure!(!target.try_exists()?, "target was created during restore");
    std::fs::rename(stage.path(), &target)?;
    let _ = stage.keep();
    storage::sync_dir(parent)?;
    println!(
        "Restored {} to {}. Start without --bootstrap.",
        config.cluster_id,
        target.display()
    );
    Ok(())
}
