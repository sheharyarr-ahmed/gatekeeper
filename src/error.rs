//! Gatekeeper's own errors and the JSON body clients get for them.
//!
//! Every error answers with the same envelope, shaped like OpenAI's:
//! `{"error": {"type": "...", "message": "..."}}`. Messages are fixed text,
//! never a URL, a header, a body or a key (Rule 1). Upstream responses pass
//! through untouched and never use this type.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("no route matches this path")]
    NotFound,
    #[error("this path does not accept that method")]
    MethodNotAllowed,
    /// The names of the dependencies that did not answer.
    #[error("{} did not answer", .0.join(" and "))]
    NotReady(Vec<&'static str>),
}

impl AppError {
    fn status(&self) -> StatusCode {
        match self {
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::NotReady(_) => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    /// The machine-readable `type` in the envelope.
    fn kind(&self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::MethodNotAllowed => "method_not_allowed",
            Self::NotReady(_) => "not_ready",
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let body = json!({
            "error": { "type": self.kind(), "message": self.to_string() }
        });
        (self.status(), Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn each_error_maps_to_its_status_and_type() {
        let cases = [
            (AppError::NotFound, StatusCode::NOT_FOUND, "not_found"),
            (
                AppError::MethodNotAllowed,
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
            ),
            (
                AppError::NotReady(vec!["redis"]),
                StatusCode::SERVICE_UNAVAILABLE,
                "not_ready",
            ),
        ];
        for (error, status, kind) in cases {
            let message = error.to_string();
            let response = error.into_response();

            assert_eq!(response.status(), status, "{kind}");
            assert_eq!(response.headers()["content-type"], "application/json");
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
}
