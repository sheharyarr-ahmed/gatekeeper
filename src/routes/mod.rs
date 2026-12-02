//! The HTTP surface: which path goes to which handler, plus request logging.

mod guard;
mod health;
mod openai;

use std::sync::Arc;

use axum::{
    Router,
    extract::DefaultBodyLimit,
    routing::{get, post},
};
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};
use tracing::Level;

use crate::{AppState, error::AppError};

pub(crate) fn router(state: Arc<AppState>) -> Router {
    // Each provider route takes bodies up to its provider's documented
    // maximum (configurable); the other routes read no body.
    let openai_body_limit = mib_to_bytes(state.openai_max_body_mib);
    Router::new()
        .route("/healthz", get(health::healthz))
        .route("/readyz", get(health::readyz))
        .route(
            "/openai/v1/chat/completions",
            post(openai::chat_completions).layer(DefaultBodyLimit::max(openai_body_limit)),
        )
        // Must stay below every `.route`: it only reaches routes added before it.
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(not_found)
        .layer(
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
        .with_state(state)
}

/// `mib` mebibytes in bytes, saturating where `usize` is too narrow.
fn mib_to_bytes(mib: u32) -> usize {
    usize::try_from(u64::from(mib) << 20).unwrap_or(usize::MAX)
}

async fn not_found() -> AppError {
    AppError::NotFound
}

async fn method_not_allowed() -> AppError {
    AppError::MethodNotAllowed
}
