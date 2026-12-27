use super::{
    Types, Vote,
    cluster::Replica,
    log::{decode, encode, err},
    machine::Manifest,
    network::AppendWire,
};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use futures::StreamExt;
use openraft::{
    Snapshot,
    raft::{AppendEntriesRequest, VoteRequest},
};
use std::{io, sync::atomic::Ordering};
use tokio::io::AsyncWriteExt;

pub fn router(replica: Replica) -> Router {
    Router::new()
        .route("/internal/{method}", post(rpc))
        .route("/internal/snapshot/{method}", post(snapshot))
        .route("/internal/snapshot/file/{id}/{hash}", post(receive))
        .layer(DefaultBodyLimit::max(64 << 20))
        .layer(middleware::from_fn_with_state(replica.clone(), authorize))
        .with_state(replica)
}
pub async fn authorize(State(node): State<Replica>, req: Request, next: Next) -> Response {
    let h = req.headers();
    let cluster = h.get("x-monster-cluster").and_then(|v| v.to_str().ok());
    let target = h
        .get("x-monster-target")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    let source = h
        .get("x-monster-source")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if cluster != Some(&node.config.cluster_id)
        || target != Some(node.config.node_id)
        || h.contains_key("origin")
        || source.is_none_or(|id| id == 0 || id == node.config.node_id || node.peer(id).is_err())
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(tls) = &node.config.tls {
        let proof = req.extensions().get::<crate::tls::ClientCertificate>();
        if proof.is_none_or(|p| source.and_then(|id| tls.peer_fingerprints.get(&id)) != Some(&p.0))
        {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    if node.net.isolated.load(Ordering::Acquire) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if node.config.dual() {
        // Two separate single-voter journals. A partner can never append,
        // vote, install a snapshot or submit an unsequenced command here.
        if source != Some(3 - node.config.node_id)
            || h.get("x-monster-pair").and_then(|v| v.to_str().ok())
                != Some(node.net.contract.as_str())
            || !matches!(
                req.uri().path(),
                "/internal/sync" | "/internal/observe" | "/internal/status"
            )
        {
            return StatusCode::CONFLICT.into_response();
        }
    } else if req.uri().path() == "/internal/sync" {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(pair) = &node.pair {
        if source != Some(3 - node.config.node_id)
            || h.get("x-monster-pair").and_then(|v| v.to_str().ok())
                != Some(node.net.contract.as_str())
        {
            return StatusCode::CONFLICT.into_response();
        }
        let path = req.uri().path();
        if matches!(
            path,
            "/internal/submit" | "/internal/barrier" | "/internal/membership"
        ) {
            return StatusCode::FORBIDDEN.into_response();
        }
        // Never advance a learner's match index before a stale replica has
        // archived its divergent state and opened the new generation.
        if path != "/internal/pair"
            && (pair.restarting()
                || h.get("x-monster-epoch")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    != Some(pair.epoch()))
        {
            return StatusCode::CONFLICT.into_response();
        }
    }
    // The pair's non-voting peer may inspect status and metric history via
    // /observe. Keep the general management channel voter-only.
    if matches!(
        req.uri().path(),
        "/internal/submit" | "/internal/barrier" | "/internal/control" | "/internal/membership"
    ) && !node
        .metrics()
        .committed_membership_config
        .voter_ids()
        .any(|id| Some(id) == source)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(req).await
}
fn reply(result: io::Result<Vec<u8>>) -> Response {
    match result {
        Ok(b) => ([("content-type", "application/octet-stream")], b).into_response(),
        Err(e) => {
            tracing::warn!("peer RPC failed: {e}");
            StatusCode::BAD_REQUEST.into_response()
        }
    }
}
async fn rpc(State(n): State<Replica>, Path(method): Path<String>, body: Bytes) -> Response {
    reply(dispatch(&n, &method, &body).await)
}
pub async fn dispatch(n: &Replica, method: &str, body: &[u8]) -> io::Result<Vec<u8>> {
    match method {
        "append" => {
            let req: AppendEntriesRequest<Types> = decode(body)?;
            let response: AppendWire = n
                .raft
                .append_entries(req)
                .await
                .map_err(err)?
                .map_err(Into::into);
            encode(&response)
        }
        "vote" | "pre-vote" => {
            let req: VoteRequest<Types> = decode(body)?;
            let result = if method == "vote" {
                n.raft.vote(req).await
            } else {
                n.raft.pre_vote(req).await
            }
            .map_err(err)?;
            encode(&result)
        }
        "barrier" => encode(&n.barrier().await),
        "submit" => encode(&n.submit(decode(body)?).await),
        "pair" => n.pair_rpc(body),
        "sync" => n.sync_rpc(body).await,
        "status" => encode(&n.status()),
        "hello" => encode(&super::membership::Hello::own(n)),
        "membership" => {
            let (id, edit) = decode(body)?;
            encode(&super::membership::apply(n, &id, &edit).await)
        }
        "pin" => {
            let (nonce, index) = decode(body)?;
            encode(&super::membership::pin(n, nonce, index))
        }
        "verify-pin" => {
            let (nonce, reuse): (String, bool) = decode(body)?;
            encode(&super::membership::digest(n, &nonce, reuse).await)
        }
        "fingerprint" => {
            let current = n.store.state.load_full();
            let index: u64 = decode(body)?;
            if current.index != index {
                return Err(err("comparison index changed"));
            }
            let digest = tokio::task::spawn_blocking(move || current.fingerprint())
                .await
                .map_err(err)?
                .map_err(err)?;
            encode(&digest)
        }
        _ => Err(err("unrecognized peer request")),
    }
}
async fn snapshot(State(n): State<Replica>, Path(method): Path<String>, body: Bytes) -> Response {
    let result = match method.as_str() {
        "start" => start(n, &body).await,
        "finish" => finish(n, &body).await,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    reply(result)
}
async fn start(n: Replica, body: &[u8]) -> io::Result<Vec<u8>> {
    let (vote, manifest): (Vote, Manifest) = decode(body)?;
    manifest.check(&n.store.disk)?;
    if manifest.id.len() != 32 || !manifest.id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(err("bad snapshot ID"));
    }
    let mut slot = n.receiving.lock().await;
    let dir = n.store.disk.tables();
    let parts = manifest.image.files().cloned().collect::<Vec<_>>();
    // Install the pin set before checking existing files, under the same lock
    // used for garbage collection. An interrupted attempt is replaced on retry.
    let pins = parts
        .iter()
        .map(|p| p.path(&dir).map_err(err))
        .collect::<io::Result<_>>()?;
    n.store.pin_incoming(pins);
    *slot = None;
    let (total, done, missing) = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let mut total = 0u64;
        let mut done = 0;
        let mut missing = vec![];
        for part in parts {
            total = total
                .checked_add(part.size)
                .ok_or_else(|| err("invalid snapshot size"))?;
            if part.path(&dir).map_err(err)?.exists() {
                part.verify(&dir).map_err(err)?;
                done += part.size
            } else {
                missing.push(part.hash)
            }
        }
        Ok((total, done, missing))
    })
    .await
    .map_err(err)??;
    n.store.transfer_bytes.store(done, Ordering::Release);
    n.store.transfer_total.store(total, Ordering::Release);
    n.store
        .transfer_index
        .store(manifest.image.index, Ordering::Release);
    *slot = Some((vote, manifest));
    encode(&missing)
}
async fn receive(
    State(n): State<Replica>,
    Path((id, hash)): Path<(String, String)>,
    body: Body,
) -> Response {
    match file(&n, &id, &hash, body).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => {
            tracing::warn!("snapshot segment rejected: {e}");
            StatusCode::BAD_REQUEST.into_response()
        }
    }
}
async fn file(n: &Replica, id: &str, hash: &str, body: Body) -> io::Result<()> {
    let part = {
        let guard = n.receiving.lock().await;
        let (_, m) = guard
            .as_ref()
            .filter(|(_, m)| m.id == id)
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
    tokio::task::spawn_blocking(move || part.publish(tmp, &dir))
        .await
        .map_err(err)?
        .map_err(err)?;
    n.store.transfer_bytes.fetch_add(size, Ordering::Release);
    Ok(())
}
async fn finish(n: Replica, body: &[u8]) -> io::Result<Vec<u8>> {
    let id: String = decode(body)?;
    let mut slot = n.receiving.lock().await;
    if slot.as_ref().is_none_or(|(_, m)| id != m.id) {
        return Err(err("inactive snapshot"));
    }
    let (vote, manifest) = slot.take().unwrap();
    let _install = n.store.work.install.start();
    let disk = n.store.disk.clone();
    let meta = manifest.meta.clone();
    let snapshot = tokio::task::spawn_blocking(move || manifest.load(&disk))
        .await
        .map_err(err)??;
    let response = n
        .raft
        .install_full_snapshot(vote, Snapshot { meta, snapshot })
        .await
        .map_err(err)?;
    n.store.transfer_total.store(0, Ordering::Release);
    n.store.incoming.lock().clear();
    encode(&response)
}
