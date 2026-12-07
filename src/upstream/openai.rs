//! OpenAI's chat completions endpoint.

use std::time::Instant;

use axum::http::{
    HeaderValue,
    header::{AUTHORIZATION, CONTENT_TYPE},
};
use secrecy::SecretString;

use super::{Reply, Timeouts, bearer, call, endpoint_url};
use crate::{
    auth::Caller,
    error::AppError,
    usage::{Exchange, Provider, Reader, openai::Prepared, writer::Sink},
};

pub(crate) struct OpenAi {
    client: reqwest::Client,
    chat_completions_url: String,
    /// `Bearer <key>`, built once and marked sensitive, so its `Debug` prints
    /// "Sensitive". `None` when no key is configured.
    authorization: Option<HeaderValue>,
    timeouts: Timeouts,
    /// Where each exchange's usage record goes.
    usage: Sink,
}

impl OpenAi {
    pub(crate) fn new(
        base_url: &str,
        api_key: Option<&SecretString>,
        client: reqwest::Client,
        timeouts: Timeouts,
        usage: Sink,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            client,
            chat_completions_url: chat_completions_url(base_url)?,
            authorization: api_key
                .map(|key| bearer(key, "GATEKEEPER_OPENAI_API_KEY"))
                .transpose()?,
            timeouts,
            usage,
        })
    }

    /// Sends `body` as given, with the server's key. Of the client's headers
    /// only `content-type` goes along: its Gatekeeper key, in `Authorization`
    /// or `x-api-key`, never does. `started` is when the request arrived,
    /// before its body was read; `caller` is whose key it carried.
    /// `drop_usage_chunk`: the route asked for usage the client did not, so
    /// the stream's usage chunk is not passed on.
    pub(crate) async fn chat_completions(
        &self,
        started: Instant,
        caller: Caller,
        content_type: Option<HeaderValue>,
        prepared: Prepared,
    ) -> Result<Reply, AppError> {
        let authorization = self
            .authorization
            .clone()
            .ok_or(AppError::ProviderNotConfigured)?;
        let mut request = self
            .client
            .post(&self.chat_completions_url)
            .header(AUTHORIZATION, authorization)
            .body(prepared.body);
        if let Some(content_type) = content_type {
            request = request.header(CONTENT_TYPE, content_type);
        }
        // Armed just before the request goes (review change 2).
        let exchange = Exchange::start(
            Provider::OpenAi,
            started,
            caller,
            prepared.facts,
            self.usage.clone(),
        );
        call(
            request,
            exchange,
            self.timeouts,
            Reader::openai(prepared.drop_usage_chunk),
        )
        .await
    }
}

/// `{base}/v1/chat/completions`, keeping any path the base has.
fn chat_completions_url(base_url: &str) -> anyhow::Result<String> {
    endpoint_url(
        base_url,
        "GATEKEEPER_OPENAI_BASE_URL",
        "/v1/chat/completions",
    )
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
}
