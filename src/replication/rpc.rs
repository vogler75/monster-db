use super::{
    Types,
    cluster::Replica,
    install,
    log::{decode, encode, err},
    network::{AppendWire, VERSION, version},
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
use openraft::raft::{AppendEntriesRequest, TransferLeaderRequest, VoteRequest};
use std::{io, sync::atomic::Ordering};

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
    // Different builds may interpret the same log entry differently. Tell the
    // sender which version runs here, and refuse everything else.
    let seen = h.get(VERSION).and_then(|v| v.to_str().ok());
    let accepted = node.net.accept_version(source.unwrap(), seen).is_ok();
    let mut response = if accepted {
        admit(node, source, req, next).await
    } else {
        StatusCode::CONFLICT.into_response()
    };
    if let Ok(own) = version().parse() {
        response.headers_mut().insert(VERSION, own);
    }
    response
}
async fn admit(node: Replica, source: Option<u64>, req: Request, next: Next) -> Response {
    let h = req.headers();
    if node.config.dual() {
        // Two separate single-voter journals. A partner can never append,
        // vote, install a snapshot or submit an unsequenced command here.
        if source != Some(3 - node.config.node_id)
            || h.get("x-monster-pair").and_then(|v| v.to_str().ok())
                != Some(node.net.contract.as_str())
            || !matches!(
                req.uri().path(),
                "/internal/sync"
                    | "/internal/observe"
                    | "/internal/status"
                    | "/internal/external-probe"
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
            "/internal/submit"
                | "/internal/external-definition"
                | "/internal/barrier"
                | "/internal/membership"
                | "/internal/handover"
                | "/internal/transfer-leader"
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
        "/internal/submit"
            | "/internal/external-definition"
            | "/internal/barrier"
            | "/internal/control"
            | "/internal/membership"
            | "/internal/handover"
            | "/internal/transfer-leader"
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
        "transfer-leader" => {
            let req: TransferLeaderRequest<Types> = decode(body)?;
            encode(&n.raft.handle_transfer_leader(req).await.map_err(err)?)
        }
        "handover" => {
            let (id, request) = decode(body)?;
            encode(&super::handover::transfer(n, &id, &request).await)
        }
        "external-definition" => {
            let (name, location): (String, String) = decode(body)?;
            encode(&n.inspect_external(&name, &location).await)
        }
        "external-probe" => {
            let (location, identity) = decode(body)?;
            let available = n.store.disk.external.status(location, identity).await == "AVAILABLE";
            encode(&available)
        }
        "barrier" => encode(&n.barrier().await),
        "submit" => encode(&n.submit(decode(body)?).await),
        "numbers" => {
            let (db, table, column, count): (String, String, usize, i64) = decode(body)?;
            encode(&n.allocate(&db, &table, column, count).await)
        }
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
        "start" => install::start(n, &body).await,
        "check" => install::check(n, &body).await,
        "finish" => install::finish(n, &body).await,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    reply(result)
}
async fn receive(
    State(n): State<Replica>,
    Path((id, hash)): Path<(String, String)>,
    body: Body,
) -> Response {
    match install::file(&n, &id, &hash, body).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => {
            tracing::warn!("snapshot segment rejected: {e}");
            StatusCode::BAD_REQUEST.into_response()
        }
    }
}
