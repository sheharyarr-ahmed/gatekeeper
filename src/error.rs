//! Gatekeeper's own errors and the JSON body clients get for them.
//!
//! Every error answers with the same envelope, shaped like OpenAI's:
//! `{"error": {"type": "...", "message": "..."}}`. Messages are fixed text,
//! never a URL, a header, a body or a key (Rule 1). Upstream responses pass
//! through untouched and never use this type.

use axum::{
    Json,
    http::{
        HeaderValue, StatusCode,
        header::{RETRY_AFTER, WWW_AUTHENTICATE},
    },
    response::{IntoResponse, Response},
};
use serde_json::json;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("the request body could not be read")]
    InvalidRequestBody,
    #[error(
        "this gateway only answers requests addressed to localhost, 127.0.0.1 or [::1] on its own port"
    )]
    HostNotAllowed,
    #[error("no route matches this path")]
    NotFound,
    #[error("this path does not accept that method")]
    MethodNotAllowed,
    /// The limit of the route that refused the body.
    #[error("the request body is larger than {limit_mib} MiB")]
    RequestTooLarge { limit_mib: u32 },
    #[error("the request content-type must be application/json")]
    UnsupportedMediaType,
    #[error("the upstream provider could not be reached")]
    UpstreamUnavailable,
    #[error("the upstream provider rejected this gateway's API key")]
    UpstreamAuthFailed,
    #[error("no API key is configured for this provider")]
    ProviderNotConfigured,
    /// The names of the dependencies that did not answer.
    #[error("{} did not answer", .0.join(" and "))]
    NotReady(Vec<&'static str>),
    #[error("the upstream provider did not answer in time")]
    UpstreamTimeout,
    #[error(
        "this gateway needs an API key: send it as Authorization: Bearer <key> or as x-api-key"
    )]
    MissingApiKey,
    #[error("the API key is not valid")]
    InvalidApiKey,
    #[error("the gateway cannot check API keys right now")]
    KeyCheckUnavailable,
    /// The whole seconds `Retry-After` gives.
    #[error("this API key is over its rate limit; retry after {retry_after_secs} s")]
    RateLimited { retry_after_secs: u64 },
    #[error("the gateway cannot check rate limits right now")]
    RateLimitUnavailable,
}

impl AppError {
    pub(crate) fn status(&self) -> StatusCode {
        match self {
            Self::InvalidRequestBody => StatusCode::BAD_REQUEST,
            Self::HostNotAllowed => StatusCode::FORBIDDEN,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::RequestTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UnsupportedMediaType => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::UpstreamUnavailable | Self::UpstreamAuthFailed => StatusCode::BAD_GATEWAY,
            Self::ProviderNotConfigured | Self::NotReady(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
            Self::MissingApiKey | Self::InvalidApiKey => StatusCode::UNAUTHORIZED,
            Self::RateLimited { .. } => StatusCode::TOO_MANY_REQUESTS,
            Self::KeyCheckUnavailable | Self::RateLimitUnavailable => {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
    }

    /// The machine-readable `type` in the envelope.
    fn kind(&self) -> &'static str {
        match self {
            Self::InvalidRequestBody => "invalid_request_body",
            Self::HostNotAllowed => "host_not_allowed",
            Self::NotFound => "not_found",
            Self::MethodNotAllowed => "method_not_allowed",
            Self::RequestTooLarge { .. } => "request_too_large",
            Self::UnsupportedMediaType => "unsupported_media_type",
            Self::UpstreamUnavailable => "upstream_unavailable",
            Self::UpstreamAuthFailed => "upstream_auth_failed",
            Self::ProviderNotConfigured => "provider_not_configured",
            Self::NotReady(_) => "not_ready",
            Self::UpstreamTimeout => "upstream_timeout",
            Self::MissingApiKey => "missing_api_key",
            Self::InvalidApiKey => "invalid_api_key",
            Self::KeyCheckUnavailable => "key_check_unavailable",
            Self::RateLimited { .. } => "rate_limited",
            Self::RateLimitUnavailable => "rate_limit_unavailable",
        }
    }

    /// The `WWW-Authenticate` challenge a 401 carries: RFC 9110 requires one.
    /// `error="invalid_token"` only when a key came, as RFC 6750 says.
    fn challenge(&self) -> Option<&'static str> {
        match self {
            Self::MissingApiKey => Some(r#"Bearer realm="gatekeeper""#),
            Self::InvalidApiKey => Some(r#"Bearer realm="gatekeeper", error="invalid_token""#),
            _ => None,
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let body = json!({
            "error": { "type": self.kind(), "message": self.to_string() }
        });
        let mut response = (self.status(), Json(body)).into_response();
        if let Some(challenge) = self.challenge() {
            response
                .headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static(challenge));
        }
        // A 429 says when to come back, in whole seconds.
        if let Self::RateLimited { retry_after_secs } = self {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from(retry_after_secs));
        }
        response
    }
}

/// Lets `?` turn a failed upstream call into 504 (the connect timeout; the
/// first-byte and idle waits are timed in `upstream`) or 502 (refused, reset,
/// unreadable reply). The cause goes to the log only, and without its URL:
/// the log rule allows no path (O17), and the startup line already names the
/// upstream's host. What is left is the error's kind and its cause, never
/// headers, so never the key.
impl From<reqwest::Error> for AppError {
    fn from(err: reqwest::Error) -> Self {
        let err = err.without_url();
        if err.is_timeout() {
            tracing::warn!(error = ?err, "upstream timed out");
            Self::UpstreamTimeout
        } else {
            tracing::warn!(error = ?err, "upstream call failed");
            Self::UpstreamUnavailable
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn each_error_maps_to_its_status_and_type() {
        let cases = [
            (
                AppError::InvalidRequestBody,
                StatusCode::BAD_REQUEST,
                "invalid_request_body",
            ),
            (
                AppError::HostNotAllowed,
                StatusCode::FORBIDDEN,
                "host_not_allowed",
            ),
            (AppError::NotFound, StatusCode::NOT_FOUND, "not_found"),
            (
                AppError::MethodNotAllowed,
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
            ),
            (
                AppError::RequestTooLarge { limit_mib: 1 },
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_too_large",
            ),
            (
                AppError::UnsupportedMediaType,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
            ),
            (
                AppError::UpstreamUnavailable,
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
            ),
            (
                AppError::UpstreamAuthFailed,
                StatusCode::BAD_GATEWAY,
                "upstream_auth_failed",
            ),
            (
                AppError::ProviderNotConfigured,
                StatusCode::SERVICE_UNAVAILABLE,
                "provider_not_configured",
            ),
            (
                AppError::NotReady(vec!["redis"]),
                StatusCode::SERVICE_UNAVAILABLE,
                "not_ready",
            ),
            (
                AppError::UpstreamTimeout,
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
            ),
            (
                AppError::MissingApiKey,
                StatusCode::UNAUTHORIZED,
                "missing_api_key",
            ),
            (
                AppError::InvalidApiKey,
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
            ),
            (
                AppError::KeyCheckUnavailable,
                StatusCode::SERVICE_UNAVAILABLE,
                "key_check_unavailable",
            ),
            (
                AppError::RateLimited {
                    retry_after_secs: 10,
                },
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
            ),
            (
                AppError::RateLimitUnavailable,
                StatusCode::SERVICE_UNAVAILABLE,
                "rate_limit_unavailable",
            ),
        ];
        for (error, status, kind) in cases {
            let message = error.to_string();
            let response = error.into_response();

            assert_eq!(response.status(), status, "{kind}");
            assert_eq!(response.headers()["content-type"], "application/json");
            // Each 401 carries its challenge, and no other error carries one.
            let challenge = match kind {
                "missing_api_key" => Some(r#"Bearer realm="gatekeeper""#),
                "invalid_api_key" => Some(r#"Bearer realm="gatekeeper", error="invalid_token""#),
                _ => None,
            };
            assert_eq!(
                response
                    .headers()
                    .get("www-authenticate")
                    .map(|value| value.to_str().expect("an ASCII header")),
                challenge,
                "{kind}"
            );
            // Only the 429 says when to retry.
            assert_eq!(
                response
                    .headers()
                    .get("retry-after")
                    .map(|value| value.to_str().expect("an ASCII header")),
                (kind == "rate_limited").then_some("10"),
                "{kind}"
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("read the body");
            let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON body");
            assert_eq!(
                body,
                json!({ "error": { "type": kind, "message": message } })
            );
        }
    }

    #[test]
    fn not_ready_names_every_dependency_that_failed() {
        assert_eq!(
            AppError::NotReady(vec!["redis"]).to_string(),
            "redis did not answer"
        );
        assert_eq!(
            AppError::NotReady(vec!["postgres", "redis"]).to_string(),
            "postgres and redis did not answer"
        );
    }

    #[test]
    fn request_too_large_names_the_limit() {
        assert_eq!(
            AppError::RequestTooLarge { limit_mib: 512 }.to_string(),
            "the request body is larger than 512 MiB"
        );
    }
}
