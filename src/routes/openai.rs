//! `POST /openai/v1/chat/completions`: OpenAI's own route, passed through.

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{State, rejection::BytesRejection},
    http::{HeaderMap, header::CONTENT_TYPE},
};

use super::{body_or_error, guard::Guarded};
use crate::{AppState, error::AppError, upstream::Reply, usage::openai::ask_for_usage};

/// Forwards the body and answers with the upstream's status, `content-type`
/// and body: a reply streamed as server-sent events is passed on event by
/// event, any other is read whole first. A request for a stream that does not
/// ask for usage is asked for it, and the usage chunk that brings is kept from
/// the client, which gets the stream it asked for (S1 answer 3); any other
/// body goes byte for byte. Gatekeeper's own errors use the JSON envelope.
/// `Guarded` runs first: a foreign Host or a non-JSON body is refused before
/// the body is read.
pub(super) async fn chat_completions(
    guarded: Guarded,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Reply, AppError> {
    let body = body_or_error(body, state.openai_max_body_mib)?;
    let (body, drop_usage_chunk) = match ask_for_usage(&body) {
        Some(edited) => (edited, true),
        None => (body, false),
    };
    state
        .openai
        .chat_completions(
            guarded.started,
            headers.get(CONTENT_TYPE).cloned(),
            body,
            drop_usage_chunk,
        )
        .await
}
