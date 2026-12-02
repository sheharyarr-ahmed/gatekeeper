//! OpenAI's chat completions endpoint, called with the body unchanged.

use anyhow::anyhow;
use axum::{
    body::Bytes,
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{AUTHORIZATION, CONTENT_TYPE},
    },
};
use secrecy::{ExposeSecret, SecretString};
use tokio::time::Instant;

use super::{Timeouts, read_whole, send};
use crate::error::AppError;

pub(crate) struct OpenAi {
    client: reqwest::Client,
    chat_completions_url: String,
    /// `Bearer <key>`, built once and marked sensitive, so its `Debug` prints
    /// "Sensitive". `None` when no key is configured.
    authorization: Option<HeaderValue>,
    timeouts: Timeouts,
}

/// The upstream's answer, read whole. S0 never reads a stream (see
/// `chat_completions`), so a failure halfway through the reply still becomes
/// a clean 502 or 504.
pub(crate) struct Reply {
    pub(crate) status: StatusCode,
    pub(crate) content_type: Option<HeaderValue>,
    pub(crate) body: Bytes,
}

impl OpenAi {
    pub(crate) fn new(
        base_url: &str,
        api_key: Option<&SecretString>,
        client: reqwest::Client,
        timeouts: Timeouts,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            client,
            chat_completions_url: chat_completions_url(base_url)?,
            authorization: api_key.map(bearer).transpose()?,
            timeouts,
        })
    }

    /// Sends `body` byte for byte with the server's key. Of the client's
    /// headers only `content-type` goes along; its `Authorization` never does.
    pub(crate) async fn chat_completions(
        &self,
        content_type: Option<HeaderValue>,
        body: Bytes,
    ) -> Result<Reply, AppError> {
        let authorization = self
            .authorization
            .clone()
            .ok_or(AppError::ProviderNotConfigured)?;
        let mut request = self
            .client
            .post(&self.chat_completions_url)
            .header(AUTHORIZATION, authorization)
            .body(body);
        if let Some(content_type) = content_type {
            request = request.header(CONTENT_TYPE, content_type);
        }

        let first_byte_deadline = Instant::now() + self.timeouts.first_byte;
        let response = send(request, first_byte_deadline).await?;
        let status = response.status();
        // The provider rejected the server's own key. Its body can quote part
        // of the key (OpenAI's does), and the client cannot fix it anyway.
        if status == StatusCode::UNAUTHORIZED {
            tracing::warn!(
                upstream_status = 401,
                "provider rejected the server's API key"
            );
            return Err(AppError::UpstreamAuthFailed);
        }
        // S0 cannot stream. A streamed reply is dropped unread, which closes
        // the connection, so it is never buffered (Rule 4), whatever parser
        // the provider used on a body the request check could not read.
        if is_event_stream(response.headers()) {
            tracing::warn!("provider answered with a stream; refused unread");
            return Err(AppError::StreamingNotSupported);
        }
        let content_type = response.headers().get(CONTENT_TYPE).cloned();
        let body = read_whole(response, first_byte_deadline, self.timeouts.idle).await?;
        Ok(Reply {
            status,
            content_type,
            body,
        })
    }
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

/// `{base}/v1/chat/completions`, joined as text: `Url::join` would drop a
/// base path such as `https://proxy.internal/openai`.
fn chat_completions_url(base_url: &str) -> anyhow::Result<String> {
    let url = reqwest::Url::parse(base_url)
        .ok()
        .filter(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.query().is_none()
                && url.fragment().is_none()
        })
        .ok_or_else(|| {
            anyhow!(
                "GATEKEEPER_OPENAI_BASE_URL must be an http or https URL without a query or fragment"
            )
        })?;
    Ok(format!(
        "{}/v1/chat/completions",
        url.as_str().trim_end_matches('/')
    ))
}

/// `Bearer <key>` as a sensitive header value. The error never includes the key.
fn bearer(key: &SecretString) -> anyhow::Result<HeaderValue> {
    let mut value =
        HeaderValue::try_from(format!("Bearer {}", key.expose_secret())).map_err(|_| {
            anyhow!("GATEKEEPER_OPENAI_API_KEY has characters an HTTP header cannot carry")
        })?;
    value.set_sensitive(true);
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_completions_url_keeps_a_base_path() {
        for (base, expected) in [
            (
                "https://api.openai.com",
                "https://api.openai.com/v1/chat/completions",
            ),
            (
                "https://api.openai.com/",
                "https://api.openai.com/v1/chat/completions",
            ),
            (
                "http://proxy.internal:8000/openai/",
                "http://proxy.internal:8000/openai/v1/chat/completions",
            ),
        ] {
            assert_eq!(chat_completions_url(base).expect("a valid base"), expected);
        }
    }

    #[test]
    fn chat_completions_url_rejects_what_cannot_be_a_base() {
        for base in [
            "",
            "api.openai.com",
            "ftp://api.openai.com",
            "https://api.openai.com/?k=v",
            "https://api.openai.com/#top",
        ] {
            assert!(chat_completions_url(base).is_err(), "{base:?}");
        }
    }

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
        let value = bearer(&"sk-test-hidden".into()).expect("a valid key");
        assert!(value.is_sensitive());
        assert!(!format!("{value:?}").contains("sk-test-hidden"));
    }

    #[test]
    fn a_key_a_header_cannot_carry_fails_without_printing_it() {
        let err = bearer(&"sk-test\nhidden".into()).expect_err("a newline is not allowed");
        assert!(!format!("{err:?}").contains("sk-test"), "{err:?}");
    }
}
