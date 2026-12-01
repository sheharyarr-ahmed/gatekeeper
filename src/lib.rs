//! Gatekeeper: a gateway in front of the OpenAI and Anthropic APIs.
//!
//! `main.rs` reads the configuration and serves [`app`] on a TCP listener.
//! The integration tests in `tests/api` serve the same router on a random
//! local port, which is why this library target exists (decision O12).

pub mod config;
mod error;
mod routes;

use axum::Router;

/// Builds the gateway's router.
pub fn app() -> Router {
    routes::router()
}
