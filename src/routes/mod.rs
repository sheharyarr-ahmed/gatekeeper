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

/// Largest request body accepted: axum's default, kept for S0 (S1 checks
/// the providers' limits). The `request_too_large` message names it.
pub(crate) const BODY_LIMIT_BYTES: usize = 2 * 1024 * 1024;

pub(crate) fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/healthz", get(health::healthz))
        .route("/readyz", get(health::readyz))
        .route(
            "/openai/v1/chat/completions",
            post(openai::chat_completions),
        )
        // Must stay below every `.route`: it only reaches routes added before it.
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(BODY_LIMIT_BYTES))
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

async fn not_found() -> AppError {
    AppError::NotFound
}

async fn method_not_allowed() -> AppError {
    AppError::MethodNotAllowed
}
