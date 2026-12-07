//! `POST /openai/v1/chat/completions`: OpenAI's own route, passed through.

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{State, rejection::BytesRejection},
    http::{HeaderMap, header::CONTENT_TYPE},
};

use super::{body_or_error, guard::Guarded};
use crate::{AppState, error::AppError, upstream::Reply, usage::openai::prepare};

/// Forwards the body and answers with the upstream's status, `content-type`
/// and body: a reply streamed as server-sent events is passed on event by
/// event, any other is read whole first. A request for a stream that does not
/// ask for usage is asked for it, and the usage chunk that brings is kept from
/// the client, which gets the stream it asked for (S1 answer 3); any other
/// body goes byte for byte. Gatekeeper's own errors use the JSON envelope.
/// `Guarded` runs first: a foreign Host, a non-JSON body, or a missing or
/// invalid key is refused before the body is read.
pub(super) async fn chat_completions(
    guarded: Guarded,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Reply, AppError> {
    let body = body_or_error(body, state.openai_max_body_mib)?;
    state
        .openai
        .chat_completions(
            guarded.started,
            guarded.caller,
            headers.get(CONTENT_TYPE).cloned(),
            prepare(body),
        )
        .await
}
