//! Anthropic's messages endpoint, called with the body unchanged.

use std::time::Instant;

use anyhow::anyhow;
use axum::{
    body::Bytes,
    http::{
        HeaderMap, HeaderName, HeaderValue,
        header::{AUTHORIZATION, CONTENT_TYPE},
    },
};
use secrecy::SecretString;

use super::{Reply, Timeouts, bearer, call, endpoint_url};
use crate::{
    auth::Caller,
    error::AppError,
    usage::{Exchange, Provider, Reader, RequestFacts, writer::Sink},
};

const ANTHROPIC_VERSION: HeaderName = HeaderName::from_static("anthropic-version");
const ANTHROPIC_BETA: HeaderName = HeaderName::from_static("anthropic-beta");
const ANTHROPIC_WORKSPACE_ID: HeaderName = HeaderName::from_static("anthropic-workspace-id");

pub(crate) struct Anthropic {
    client: reqwest::Client,
    messages_url: String,
    /// `Bearer <key>`, built once and marked sensitive, so its `Debug` prints
    /// "Sensitive". `None` when no key is configured. Bearer is the main
    /// header in Anthropic's API docs; `x-api-key` is the legacy fallback.
    authorization: Option<HeaderValue>,
    /// `anthropic-workspace-id`, from the setting. The server's key decides
    /// the workspace, never the client.
    workspace_id: Option<HeaderValue>,
    timeouts: Timeouts,
    /// Where each exchange's usage record goes.
    usage: Sink,
}

impl Anthropic {
    pub(crate) fn new(
        base_url: &str,
        api_key: Option<&SecretString>,
        workspace_id: Option<&str>,
        client: reqwest::Client,
        timeouts: Timeouts,
        usage: Sink,
    ) -> anyhow::Result<Self> {
        let workspace_id = workspace_id
            .map(|id| {
                HeaderValue::from_str(id).map_err(|_| {
                    anyhow!(
                        "GATEKEEPER_ANTHROPIC_WORKSPACE_ID has characters an HTTP header cannot carry"
                    )
                })
            })
            .transpose()?;
        Ok(Self {
            client,
            messages_url: endpoint_url(base_url, "GATEKEEPER_ANTHROPIC_BASE_URL", "/v1/messages")?,
            authorization: api_key
                .map(|key| bearer(key, "GATEKEEPER_ANTHROPIC_API_KEY"))
                .transpose()?,
            workspace_id,
            timeouts,
            usage,
        })
    }

    /// Sends `body` byte for byte with the server's key. Of the client's
    /// headers only `content-type`, `anthropic-version` and every
    /// `anthropic-beta` go along, as sent: no default version is added, so a
    /// request without one gets Anthropic's own 400. The client's credentials,
    /// its Gatekeeper key included, and its workspace never travel. `started`
    /// is when the request arrived, before its body was read; `caller` is
    /// whose key it carried.
    pub(crate) async fn messages(
        &self,
        started: Instant,
        caller: Caller,
        headers: &HeaderMap,
        body: Bytes,
        facts: RequestFacts,
    ) -> Result<Reply, AppError> {
        let authorization = self
            .authorization
            .clone()
            .ok_or(AppError::ProviderNotConfigured)?;
        let mut request = self
            .client
            .post(&self.messages_url)
            .header(AUTHORIZATION, authorization)
            .body(body);
        // The first content-type, the one the guard checked.
        if let Some(content_type) = headers.get(CONTENT_TYPE) {
            request = request.header(CONTENT_TYPE, content_type.clone());
        }
        // Every occurrence, in order: betas may come in several headers.
        for name in [ANTHROPIC_VERSION, ANTHROPIC_BETA] {
            for value in headers.get_all(&name) {
                request = request.header(name.clone(), value.clone());
            }
        }
        if let Some(workspace_id) = &self.workspace_id {
            request = request.header(ANTHROPIC_WORKSPACE_ID, workspace_id.clone());
        }
        // Armed just before the request goes (review change 2).
        let exchange = Exchange::start(
            Provider::Anthropic,
            started,
            caller,
            facts,
            self.usage.clone(),
        );
        call(request, exchange, self.timeouts, Reader::anthropic()).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::usage::writer::test_sink;

    fn anthropic(base_url: &str, workspace_id: Option<&str>) -> anyhow::Result<Anthropic> {
        let timeouts = Timeouts {
            first_byte: Duration::from_secs(1),
            idle: Duration::from_secs(1),
        };
        Anthropic::new(
            base_url,
            None,
            workspace_id,
            reqwest::Client::new(),
            timeouts,
            test_sink().0,
        )
    }

    #[test]
    fn messages_url_keeps_a_base_path() {
        for (base, expected) in [
            (
                "https://api.anthropic.com",
                "https://api.anthropic.com/v1/messages",
            ),
            (
                "http://proxy.internal:8000/anthropic/",
                "http://proxy.internal:8000/anthropic/v1/messages",
            ),
        ] {
            let anthropic = anthropic(base, None).expect("a valid base");
            assert_eq!(anthropic.messages_url, expected);
        }
    }

    #[test]
    fn startup_errors_name_the_anthropic_settings() {
        let err = anthropic("api.anthropic.com", None)
            .err()
            .expect("a base without a scheme is refused");
        assert!(
            err.to_string().contains("GATEKEEPER_ANTHROPIC_BASE_URL"),
            "{err}"
        );
        let err = anthropic("https://api.anthropic.com", Some("wrkspc\n"))
            .err()
            .expect("a newline is refused");
        assert!(
            err.to_string()
                .contains("GATEKEEPER_ANTHROPIC_WORKSPACE_ID"),
            "{err}"
        );
    }
}
