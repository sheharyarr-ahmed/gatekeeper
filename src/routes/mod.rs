//! The HTTP surface: which path goes to which handler, plus request logging.

mod health;

use axum::{Router, routing::get};
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};
use tracing::Level;

pub(crate) fn router() -> Router {
    Router::new().route("/healthz", get(health::healthz)).layer(
        // One log line per request: method, path, status, latency.
        // Headers stay out of the log: they carry API keys (Rule 1).
        TraceLayer::new_for_http()
            .make_span_with(
                DefaultMakeSpan::new()
                    .level(Level::INFO)
                    .include_headers(false),
            )
            .on_response(
                DefaultOnResponse::new()
                    .level(Level::INFO)
                    .include_headers(false),
            ),
    )
}
