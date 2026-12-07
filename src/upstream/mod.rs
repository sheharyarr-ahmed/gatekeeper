//! Calls to the providers: one HTTP client, one connection pool, for all of them.

pub(crate) mod anthropic;
pub(crate) mod openai;

use std::time::Duration;

use anyhow::anyhow;
use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderValue, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use secrecy::{ExposeSecret, SecretString};
use tokio::time::{Instant, timeout_at};

use crate::{
    error::AppError,
    stream::Forward,
    usage::{Exchange, Outcome, Reader},
};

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

/// The base URL, checked: http or https, a host, and no user info, query or
/// fragment. `setting` names the variable it came from, for the error, which
/// never repeats the URL.
fn checked_base(base_url: &str, setting: &str) -> anyhow::Result<reqwest::Url> {
    let url = reqwest::Url::parse(base_url)
        .ok()
        .filter(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.query().is_none()
                && url.fragment().is_none()
        })
        .ok_or_else(|| {
            anyhow!("{setting} must be an http or https URL without a query or fragment")
        })?;
    // The provider key has its own setting. A password in the URL would be
    // within reach of every line that ever printed the URL (O17).
    anyhow::ensure!(
        url.username().is_empty() && url.password().is_none(),
        "{setting} must not carry a user name or password"
    );
    Ok(url)
}

/// `{base}{path}`, joined as text: `Url::join` would drop a base path such
/// as `https://proxy.internal/openai`. `setting` names the variable the base
/// came from, for the error.
fn endpoint_url(base_url: &str, setting: &str, path: &str) -> anyhow::Result<String> {
    let url = checked_base(base_url, setting)?;
    Ok(format!("{}{path}", url.as_str().trim_end_matches('/')))
}

/// Where an upstream's requests go, as the startup line logs it (O17): never
/// the path, user info or a key.
#[derive(Debug, PartialEq)]
pub(crate) struct Target {
    pub(crate) scheme: String,
    /// An IPv6 address keeps its brackets: `[::1]`.
    pub(crate) host: String,
    /// The URL's own port, or its scheme's default.
    pub(crate) port: u16,
}

impl Target {
    /// The target of the base URL in `setting`, checked as every base URL is.
    pub(crate) fn of(base_url: &str, setting: &str) -> anyhow::Result<Self> {
        let url = checked_base(base_url, setting)?;
        Ok(Self {
            scheme: url.scheme().to_owned(),
            // Never empty: the check above requires a host.
            host: url.host_str().unwrap_or_default().to_owned(),
            // Never 0: http and https both have a known default.
            port: url.port_or_known_default().unwrap_or_default(),
        })
    }
}

/// `Bearer <key>` as a sensitive header value, so its `Debug` prints
/// "Sensitive". The error names `setting`, never the key.
fn bearer(key: &SecretString, setting: &str) -> anyhow::Result<HeaderValue> {
    let mut value = HeaderValue::try_from(format!("Bearer {}", key.expose_secret()))
        .map_err(|_| anyhow!("{setting} has characters an HTTP header cannot carry"))?;
    value.set_sensitive(true);
    Ok(value)
}

/// How long Gatekeeper waits on an upstream after connecting.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timeouts {
    /// From sending the request to the first bytes of the reply's body; for
    /// a stream, to its first event.
    pub(crate) first_byte: Duration,
    /// The longest silence between two chunks of the reply after the first.
    pub(crate) idle: Duration,
}

/// The upstream's answer, as the client gets it: its status, its
/// content-type and its body. Gatekeeper sends no other header.
pub(crate) enum Reply {
    /// Read whole before answering, so a failure midway is still a clean 502
    /// or 504.
    Whole {
        status: StatusCode,
        content_type: Option<HeaderValue>,
        body: Bytes,
    },
    /// A stream whose first event has arrived; the rest is passed on as it
    /// comes. Boxed: the stream's state is far larger than a whole reply's.
    Stream {
        status: StatusCode,
        content_type: Option<HeaderValue>,
        body: Box<Forward>,
    },
}

impl Reply {
    fn status(&self) -> StatusCode {
        match self {
            Self::Whole { status, .. } | Self::Stream { status, .. } => *status,
        }
    }
}

impl IntoResponse for Reply {
    fn into_response(self) -> Response {
        let (status, content_type, body) = match self {
            Self::Whole {
                status,
                content_type,
                body,
            } => (status, content_type, Body::from(body)),
            Self::Stream {
                status,
                content_type,
                body,
            } => (status, content_type, Body::from_stream(body)),
        };
        let mut response = Response::new(body);
        *response.status_mut() = status;
        if let Some(content_type) = content_type {
            response.headers_mut().insert(CONTENT_TYPE, content_type);
        }
        response
    }
}

/// Sends `request` and answers with the upstream's reply. A reply with the
/// content-type `text/event-stream` is streamed once its first event has
/// arrived; any other is read whole. `exchange` is armed before the request
/// goes, so it sees every ending, a cancelled handler included. `reader`
/// reads the reply's usage for it, in the provider's format.
pub(crate) async fn call(
    request: reqwest::RequestBuilder,
    mut exchange: Exchange,
    timeouts: Timeouts,
    reader: Reader,
) -> Result<Reply, AppError> {
    let first_byte_deadline = Instant::now() + timeouts.first_byte;
    let reply = match answer(
        request,
        first_byte_deadline,
        timeouts,
        reader,
        &mut exchange,
    )
    .await
    {
        Ok(reply) => reply,
        Err(err) => {
            exchange.fail(&err);
            return Err(err);
        }
    };
    exchange.set_status(reply.status());
    Ok(match reply {
        Reply::Whole { .. } => {
            exchange.finish(Outcome::Completed);
            reply
        }
        Reply::Stream {
            status,
            content_type,
            mut body,
        } => {
            body.attach(exchange);
            Reply::Stream {
                status,
                content_type,
                body,
            }
        }
    })
}

/// Reads the reply: a stream up to its first event, with `reader` going
/// along to read the rest; any other body whole, its usage recorded on
/// `exchange` at once.
async fn answer(
    request: reqwest::RequestBuilder,
    first_byte_deadline: Instant,
    timeouts: Timeouts,
    mut reader: Reader,
    exchange: &mut Exchange,
) -> Result<Reply, AppError> {
    let response = send(request, first_byte_deadline).await?;
    let status = response.status();
    // The provider rejected the server's own key. Its body can quote part of
    // the key (OpenAI's does), and the client cannot fix it anyway.
    if status == StatusCode::UNAUTHORIZED {
        tracing::warn!(
            upstream_status = 401,
            "provider rejected the server's API key"
        );
        return Err(AppError::UpstreamAuthFailed);
    }
    let content_type = response.headers().get(CONTENT_TYPE).cloned();
    if is_event_stream(response.headers()) {
        exchange.set_streamed();
        let mut body = Box::new(Forward::new(response, reader, timeouts.idle));
        body.first_event(first_byte_deadline).await?;
        Ok(Reply::Stream {
            status,
            content_type,
            body,
        })
    } else {
        let body = read_whole(response, first_byte_deadline, timeouts.idle).await?;
        // An error reply carries no usage: its tokens stay empty.
        if status.is_success() {
            reader.whole(&body);
            exchange.record(reader.take_usage());
        }
        Ok(Reply::Whole {
            status,
            content_type,
            body,
        })
    }
}

/// Sends `request`, waiting until `deadline` for the reply's status and
/// headers. Running out is 504 `upstream_timeout`.
async fn send(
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
async fn read_whole(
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

/// True when the content-type is `text/event-stream`, the media type both
/// providers stream with. Parameters and letter case are ignored.
fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("text/event-stream"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_stream_is_recognised_with_parameters_and_any_case() {
        for (content_type, expected) in [
            (Some("text/event-stream"), true),
            (Some("text/event-stream; charset=utf-8"), true),
            (Some("Text/Event-Stream"), true),
            (Some("application/json"), false),
            (None, false),
        ] {
            let mut headers = HeaderMap::new();
            if let Some(content_type) = content_type {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
            }
            assert_eq!(is_event_stream(&headers), expected, "{content_type:?}");
        }
    }

    #[test]
    fn the_authorization_header_never_prints_the_key() {
        let value =
            bearer(&"sk-test-hidden".into(), "GATEKEEPER_OPENAI_API_KEY").expect("a valid key");
        assert!(value.is_sensitive());
        assert!(!format!("{value:?}").contains("sk-test-hidden"));
    }

    #[test]
    fn a_key_a_header_cannot_carry_fails_without_printing_it() {
        let err = bearer(&"sk-test\nhidden".into(), "GATEKEEPER_OPENAI_API_KEY")
            .expect_err("a newline is not allowed");
        assert!(!format!("{err:?}").contains("sk-test"), "{err:?}");
    }

    #[test]
    fn a_base_url_with_user_info_is_refused() {
        for base in [
            "http://someone@127.0.0.1:9000",
            "http://someone:pass-not-a-secret@127.0.0.1:9000/openai",
            "http://:pass-not-a-secret@127.0.0.1:9000",
        ] {
            let endpoint = endpoint_url(base, "GATEKEEPER_OPENAI_BASE_URL", "/v1/chat/completions")
                .expect_err("user info is refused");
            let target =
                Target::of(base, "GATEKEEPER_OPENAI_BASE_URL").expect_err("user info is refused");
            // Equal to the fixed text: it names the setting, and it holds
            // neither the user nor the password.
            for err in [endpoint, target] {
                assert_eq!(
                    format!("{err:#}"),
                    "GATEKEEPER_OPENAI_BASE_URL must not carry a user name or password",
                    "{base}"
                );
            }
        }
    }

    #[test]
    fn the_upstream_target_is_scheme_host_and_port() {
        for (base, scheme, host, port) in [
            ("http://127.0.0.1:9000", "http", "127.0.0.1", 9000),
            ("http://127.0.0.1:9000/", "http", "127.0.0.1", 9000),
            ("https://api.openai.com", "https", "api.openai.com", 443),
            (
                "https://api.anthropic.com:443/",
                "https",
                "api.anthropic.com",
                443,
            ),
            (
                "http://proxy.internal/openai/v1-proxy/",
                "http",
                "proxy.internal",
                80,
            ),
            ("http://[::1]:9000/anthropic", "http", "[::1]", 9000),
        ] {
            let expected = Target {
                scheme: scheme.into(),
                host: host.into(),
                port,
            };
            let target = Target::of(base, "GATEKEEPER_OPENAI_BASE_URL").expect("a valid base");
            assert_eq!(target, expected, "{base}");
        }
    }
}
