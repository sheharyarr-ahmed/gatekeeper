//! `POST /openai/v1/chat/completions`: OpenAI's own route, passed through.

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{State, rejection::BytesRejection},
    http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
};

use super::guard::Guarded;
use crate::{AppState, error::AppError, upstream::Reply};

/// Forwards the body unchanged and answers with the upstream's status,
/// `content-type` and body: a reply streamed as server-sent events is passed
/// on event by event, any other is read whole first. Gatekeeper's own errors
/// use the JSON envelope. `Guarded` runs first: a foreign Host or a non-JSON
/// body is refused before the body is read.
pub(super) async fn chat_completions(
    guarded: Guarded,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Reply, AppError> {
    let body = body.map_err(|rejection| match rejection.status() {
        StatusCode::PAYLOAD_TOO_LARGE => AppError::RequestTooLarge {
            limit_mib: state.openai_max_body_mib,
        },
        _ => AppError::InvalidRequestBody,
    })?;
    state
        .openai
        .chat_completions(guarded.started, headers.get(CONTENT_TYPE).cloned(), body)
        .await
}

/// True when the body is a JSON object whose `stream` is `true`. With a
/// repeated key the last one wins, as in Python's and Go's JSON parsers.
/// Anything else (no `stream`, `false`, not JSON) is for the provider to judge.
/// Whether a reply is streamed follows the reply's content-type, not this
/// flag, so a body serde_json cannot read but the provider can (a leading BOM,
/// a lone surrogate escape, nesting past 128 levels) still streams.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the usage path reads the stream flag from a later commit"
    )
)]
fn asks_for_stream(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .is_ok_and(|json| json.get("stream").and_then(serde_json::Value::as_bool) == Some(true))
}

#[cfg(test)]
mod tests {
    use super::asks_for_stream;

    #[test]
    fn only_a_true_stream_flag_counts_as_streaming() {
        assert!(asks_for_stream(br#"{"model":"m","stream":true}"#));
        for body in [
            r#"{"model":"m"}"#,
            r#"{"model":"m","stream":false}"#,
            r#"{"model":"m","stream":"true"}"#,
            r#"[{"stream":true}]"#,
            "not json",
            "",
        ] {
            assert!(!asks_for_stream(body.as_bytes()), "{body:?}");
        }
    }

    #[test]
    fn a_repeated_stream_key_follows_the_last_one() {
        assert!(asks_for_stream(br#"{"stream":false,"stream":true}"#));
        assert!(!asks_for_stream(br#"{"stream":true,"stream":false}"#));
    }
}
