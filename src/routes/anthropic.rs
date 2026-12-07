//! `POST /anthropic/v1/messages`: Anthropic's own route, passed through.

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{State, rejection::BytesRejection},
    http::HeaderMap,
};

use super::{body_or_error, guard::Guarded};
use crate::{AppState, error::AppError, upstream::Reply, usage::anthropic::read_request};

/// Forwards the body unchanged, with the headers `upstream::anthropic`
/// allows, and answers as the OpenAI route does: the upstream's status,
/// `content-type` and body, a stream passed on event by event. `Guarded`
/// runs first: a foreign Host, a non-JSON body, or a missing or invalid key
/// is refused before the body is read.
pub(super) async fn messages(
    guarded: Guarded,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Reply, AppError> {
    let body = body_or_error(body, state.anthropic_max_body_mib)?;
    let facts = read_request(&body);
    state
        .anthropic
        .messages(guarded.started, guarded.caller, &headers, body, facts)
        .await
}
