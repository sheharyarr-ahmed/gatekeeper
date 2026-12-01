//! OpenAI's chat completions endpoint, called with the body unchanged.

use anyhow::anyhow;
use axum::{
    body::Bytes,
    http::{
        HeaderValue, StatusCode,
        header::{AUTHORIZATION, CONTENT_TYPE},
    },
};
use secrecy::{ExposeSecret, SecretString};

use crate::error::AppError;

pub(crate) struct OpenAi {
    client: reqwest::Client,
    chat_completions_url: String,
    /// `Bearer <key>`, built once and marked sensitive, so its `Debug` prints
    /// "Sensitive". `None` when no key is configured.
    authorization: Option<HeaderValue>,
}

/// The upstream's answer, read whole. S0 never forwards a stream, so a
/// failure halfway through the reply still becomes a clean 502 or 504.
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
    ) -> anyhow::Result<Self> {
        Ok(Self {
            client,
            chat_completions_url: chat_completions_url(base_url)?,
            authorization: api_key.map(bearer).transpose()?,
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

        let response = request.send().await?;
        let status = response.status();
        let content_type = response.headers().get(CONTENT_TYPE).cloned();
        let body = response.bytes().await?;
        Ok(Reply {
            status,
            content_type,
            body,
        })
    }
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
