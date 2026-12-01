//! Gatekeeper: a gateway in front of the OpenAI and Anthropic APIs.
//!
//! `main.rs` reads the configuration and serves [`app`] on a TCP listener.
//! The integration tests in `tests/api` serve the same router on a random
//! local port, which is why this library target exists (decision O12).

pub mod config;
mod error;
mod routes;

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use axum::Router;
use secrecy::ExposeSecret;
use sqlx::{PgPool, postgres::PgPoolOptions};

use crate::config::Config;

/// How long `/readyz` waits for each dependency.
const READY_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// What every handler can reach. Handlers share one copy behind an `Arc`:
/// the router clones the `Arc` (a pointer and a counter) per request, never
/// the pools inside it.
pub(crate) struct AppState {
    pub(crate) db: PgPool,
    pub(crate) redis: redis::Client,
}

impl AppState {
    fn new(config: Config) -> anyhow::Result<Self> {
        let db = PgPoolOptions::new()
            // sqlx waits 30 s for a connection by default; a down Postgres
            // must not hold `/readyz` that long.
            .acquire_timeout(READY_CHECK_TIMEOUT)
            .connect_lazy(config.database_url.expose_secret())
            .context("DATABASE_URL is not a valid Postgres URL")?;
        let redis = redis::Client::open(config.redis_url.expose_secret())
            .context("REDIS_URL is not a valid Redis URL")?;
        Ok(Self { db, redis })
    }
}

/// Builds the gateway: shared state plus routes. Fails only on a malformed
/// setting. Postgres and Redis are not contacted until a request needs them,
/// so the gateway starts while they are down and `/readyz` says so.
pub fn app(config: Config) -> anyhow::Result<Router> {
    let state = AppState::new(config)?;
    Ok(routes::router(Arc::new(state)))
}
