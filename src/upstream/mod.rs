//! Calls to the providers: one HTTP client, one connection pool, for all of them.

pub(crate) mod openai;

use std::time::Duration;

use axum::body::Bytes;
use tokio::time::{Instant, timeout_at};

use crate::error::AppError;

/// Connect timeout for every upstream; the official OpenAI and Anthropic
/// Python SDKs use the same 5 s.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn http_client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        // No timeout on the whole exchange: a long reply that keeps coming is
        // never cut. `Timeouts` bounds the wait for the first byte and each
        // silence after it.
        // A gateway hands the provider's redirect back; it does not follow it.
        .redirect(reqwest::redirect::Policy::none())
        // Proxy variables in the environment are ignored, so where requests
        // (and the provider key) go never depends on the machine.
        .no_proxy()
        .build()
}

/// How long Gatekeeper waits on an upstream after connecting.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timeouts {
    /// From sending the request to the first bytes of the reply's body.
    pub(crate) first_byte: Duration,
    /// The longest silence between two chunks of the reply after the first.
    pub(crate) idle: Duration,
}

/// Sends `request`, waiting until `deadline` for the reply's status and
/// headers. Running out is 504 `upstream_timeout`.
pub(crate) async fn send(
    request: reqwest::RequestBuilder,
    deadline: Instant,
) -> Result<reqwest::Response, AppError> {
    match timeout_at(deadline, request.send()).await {
        Ok(response) => Ok(response?),
        Err(_) => Err(first_byte_timed_out()),
    }
}

/// Reads a reply whole: its first chunk by `first_byte_deadline`, then each
/// next chunk within `idle` of the one before. Running out of either is 504
/// `upstream_timeout`; a reply that keeps coming is read to the end.
pub(crate) async fn read_whole(
    mut response: reqwest::Response,
    first_byte_deadline: Instant,
    idle: Duration,
) -> Result<Bytes, AppError> {
    let mut body = Vec::new();
    let mut deadline = first_byte_deadline;
    let mut first = true;
    loop {
        match timeout_at(deadline, response.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                body.extend_from_slice(&chunk);
                deadline = Instant::now() + idle;
                first = false;
            }
            Ok(Ok(None)) => return Ok(Bytes::from(body)),
            Ok(Err(err)) => return Err(err.into()),
            Err(_) if first => return Err(first_byte_timed_out()),
            Err(_) => {
                tracing::warn!("upstream went quiet past the idle timeout mid-reply");
                return Err(AppError::UpstreamTimeout);
            }
        }
    }
}

fn first_byte_timed_out() -> AppError {
    tracing::warn!("upstream sent nothing within the first-byte timeout");
    AppError::UpstreamTimeout
}
