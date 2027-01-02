//! Same-origin management console. All resources are packaged with the node.
use axum::{
    Router,
    http::header,
    response::{IntoResponse, Redirect, Response},
    routing::get,
};
const POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

async fn home() -> Redirect {
    Redirect::temporary("/ui/")
}

fn asset(mime: &'static str, text: &'static str) -> Response {
    (
        [
            (header::CONTENT_TYPE, mime),
            (header::CACHE_CONTROL, "no-cache"),
            (header::CONTENT_SECURITY_POLICY, POLICY),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        text,
    )
        .into_response()
}
pub fn routes<S: Clone + Send + Sync + 'static>() -> Router<S> {
    const JS: &str = "text/javascript; charset=utf-8";
    Router::new()
        .route("/", get(home))
        .route("/ui", get(home))
        .route(
            "/ui/",
            get(|| async { asset("text/html; charset=utf-8", include_str!("../ui/index.html")) }),
        )
        .route(
            "/ui/console.css",
            get(|| async { asset("text/css; charset=utf-8", include_str!("../ui/console.css")) }),
        )
        .route(
            "/ui/brand.svg",
            get(|| async { asset("image/svg+xml", include_str!("../ui/brand.svg")) }),
        )
        .route(
            "/ui/operations.graphql",
            get(|| async {
                asset(
                    "text/plain; charset=utf-8",
                    include_str!("../api/examples/dashboard.graphql"),
                )
            }),
        )
        .route(
            "/ui/console.js",
            get(|| async { asset(JS, include_str!("../ui/console.js")) }),
        )
        .route(
            "/ui/active-active.js",
            get(|| async { asset(JS, include_str!("../ui/active-active.js")) }),
        )
        .route(
            "/ui/core.js",
            get(|| async { asset(JS, include_str!("../ui/core.js")) }),
        )
        .route(
            "/ui/catalog.js",
            get(|| async { asset(JS, include_str!("../ui/catalog.js")) }),
        )
        .route(
            "/ui/compaction.js",
            get(|| async { asset(JS, include_str!("../ui/compaction.js")) }),
        )
        .route(
            "/ui/storage.js",
            get(|| async { asset(JS, include_str!("../ui/storage.js")) }),
        )
        .route(
            "/ui/graphs.js",
            get(|| async { asset(JS, include_str!("../ui/graphs.js")) }),
        )
        .route(
            "/ui/graph-edit.js",
            get(|| async { asset(JS, include_str!("../ui/graph-edit.js")) }),
        )
        .route(
            "/ui/graph-query.js",
            get(|| async { asset(JS, include_str!("../ui/graph-query.js")) }),
        )
        .route(
            "/ui/graph-view.js",
            get(|| async { asset(JS, include_str!("../ui/graph-view.js")) }),
        )
        .route(
            "/ui/d3-force.js",
            get(|| async { asset(JS, include_str!("../ui/d3-force.js")) }),
        )
        .route(
            "/ui/editor.js",
            get(|| async { asset(JS, include_str!("../ui/editor.js")) }),
        )
        .route(
            "/ui/plan.js",
            get(|| async { asset(JS, include_str!("../ui/plan.js")) }),
        )
        .route(
            "/ui/statements.js",
            get(|| async { asset(JS, include_str!("../ui/statements.js")) }),
        )
        .route(
            "/ui/startup.js",
            get(|| async { asset(JS, include_str!("../ui/startup.js")) }),
        )
        .route(
            "/ui/charts.js",
            get(|| async { asset(JS, include_str!("../ui/charts.js")) }),
        )
        .layer(tower_http::compression::CompressionLayer::new().gzip(true))
}
