//! The HTTP surface: which path goes to which handler, plus request logging.

mod anthropic;
mod guard;
mod health;
mod openai;

use std::sync::Arc;

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, MatchedPath, Request, rejection::BytesRejection},
    http::StatusCode,
    routing::{get, post},
};
use tower_http::trace::{DefaultOnResponse, TraceLayer};
use tracing::{Level, Span};

use crate::{AppState, error::AppError};

pub(crate) fn router(state: Arc<AppState>) -> Router {
    // Each provider route takes bodies up to its provider's documented
    // maximum (configurable); the other routes read no body.
    let openai_body_limit = mib_to_bytes(state.openai_max_body_mib);
    let anthropic_body_limit = mib_to_bytes(state.anthropic_max_body_mib);
    Router::new()
        .route("/healthz", get(health::healthz))
        .route("/readyz", get(health::readyz))
        .route(
            "/openai/v1/chat/completions",
            post(openai::chat_completions).layer(DefaultBodyLimit::max(openai_body_limit)),
        )
        .route(
            "/anthropic/v1/messages",
            post(anthropic::messages).layer(DefaultBodyLimit::max(anthropic_body_limit)),
        )
        // Must stay below every `.route`: it only reaches routes added before it.
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(not_found)
        .layer(
            // One log line per request: method, the matched route, status,
            // latency. Headers stay out of the log: they carry API keys
            // (Rule 1).
            TraceLayer::new_for_http()
                .make_span_with(request_span)
                .on_response(
                    DefaultOnResponse::new()
                        .level(Level::INFO)
                        .include_headers(false),
                ),
        )
        .with_state(state)
}

/// The request's span: its method and the route it matched, or `unmatched`.
/// Never its URI: a client can put a key in the query, or in the path of a
/// wrong base URL (O17). Each route is a fixed path, so nothing here comes
/// from the client's URI. `Router::layer` runs this after routing, so the
/// matched route is already known.
fn request_span(request: &Request) -> Span {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str);
    tracing::info_span!("request", method = %request.method(), route = %route)
}

/// The request body, or the error for one that could not be read: 413 naming
/// the route's limit when it was too large, 400 otherwise.
fn body_or_error(body: Result<Bytes, BytesRejection>, limit_mib: u32) -> Result<Bytes, AppError> {
    body.map_err(|rejection| match rejection.status() {
        StatusCode::PAYLOAD_TOO_LARGE => AppError::RequestTooLarge { limit_mib },
        _ => AppError::InvalidRequestBody,
    })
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
