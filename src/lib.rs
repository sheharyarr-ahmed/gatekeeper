//! Gatekeeper: a gateway in front of the OpenAI and Anthropic APIs.
//!
//! `main.rs` either serves [`app`] on a TCP listener or runs a command of
//! the keys CLI ([`cli`]).
//! The integration tests in `tests/api` serve the same router on a random
//! local port, which is why this library target exists (decision O12).

mod auth;
pub mod cli;
pub mod config;
mod error;
pub mod keys;
mod ratelimit;
mod routes;
mod stream;
pub mod telemetry;
mod upstream;
mod usage;

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use axum::Router;
use secrecy::ExposeSecret;
use sqlx::{PgPool, postgres::PgPoolOptions};

use crate::{
    config::Config,
    ratelimit::{Limit, Limiter},
    upstream::{Target, Timeouts, anthropic::Anthropic, openai::OpenAi},
    usage::{prices::Prices, writer},
};

/// How long `/readyz` waits for each dependency.
const READY_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// What every handler can reach. Handlers share one copy behind an `Arc`:
/// the router clones the `Arc` (a pointer and a counter) per request, never
/// the pools inside it.
pub(crate) struct AppState {
    pub(crate) db: PgPool,
    pub(crate) redis: redis::Client,
    /// The rate limit, with its own Redis connection that reconnects on
    /// its own.
    pub(crate) limiter: Limiter,
    pub(crate) openai: OpenAi,
    /// The port the gateway serves on: the Host guard accepts only this one
    /// (O13).
    pub(crate) listen_port: u16,
    /// The OpenAI route's body limit, in MiB, for its 413 message.
    pub(crate) openai_max_body_mib: u32,
    pub(crate) anthropic: Anthropic,
    /// The Anthropic route's body limit, in MiB, for its 413 message.
    pub(crate) anthropic_max_body_mib: u32,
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
        let limiter = Limiter::new(
            redis.clone(),
            config.redis_prefix.clone(),
            Limit {
                per_minute: config.rate_limit_per_minute,
                burst: config.rate_limit_burst,
            },
        )?;
        let prices = Prices::load(&config.prices_file)?;
        // The usage writer owns the price table and prices each row off the
        // response path; both upstream clients feed it.
        let usage = writer::start(db.clone(), prices);
        let client = upstream::http_client().context("could not build the upstream HTTP client")?;
        let timeouts = Timeouts {
            first_byte: config.upstream_first_byte_timeout,
            idle: config.upstream_idle_timeout,
        };
        // One client for both providers: clones share its connection pool.
        let openai = OpenAi::new(
            &config.openai_base_url,
            config.openai_api_key.as_ref(),
            client.clone(),
            timeouts,
            usage.clone(),
        )?;
        let anthropic = Anthropic::new(
            &config.anthropic_base_url,
            config.anthropic_api_key.as_ref(),
            config.anthropic_workspace_id.as_deref(),
            client,
            timeouts,
            usage,
        )?;
        // One line per upstream, so a run aimed at the wrong place shows at
        // once (O17): its scheme, host and port, never its path, user info
        // or a key.
        for (provider, base_url, setting) in [
            (
                "openai",
                &config.openai_base_url,
                "GATEKEEPER_OPENAI_BASE_URL",
            ),
            (
                "anthropic",
                &config.anthropic_base_url,
                "GATEKEEPER_ANTHROPIC_BASE_URL",
            ),
        ] {
            let Target { scheme, host, port } = Target::of(base_url, setting)?;
            tracing::info!(
                provider,
                scheme = scheme.as_str(),
                host = host.as_str(),
                port,
                "upstream configured"
            );
        }
        Ok(Self {
            db,
            redis,
            limiter,
            openai,
            listen_port: config.listen_addr.port(),
            openai_max_body_mib: config.openai_max_body_mib,
            anthropic,
            anthropic_max_body_mib: config.anthropic_max_body_mib,
        })
    }
}

/// Builds the gateway: shared state plus routes. Fails only on a malformed
/// setting or price table. Call it on a Tokio runtime: it starts the usage
/// writer, which migrates Postgres in the background and retries until
/// Postgres answers. Nothing else contacts Postgres or Redis until a request
/// needs them, so the gateway starts while they are down and `/readyz` says
/// so.
pub fn app(config: Config) -> anyhow::Result<Router> {
    let state = AppState::new(config)?;
    Ok(routes::router(Arc::new(state)))
}

#[cfg(test)]
mod tests {
    use super::*;

    // A runtime, as in main: building the Postgres pool spawns a task.
    #[tokio::test]
    async fn startup_stops_naming_a_missing_price_file() {
        let config = Config {
            prices_file: "no/such/prices.toml".into(),
            ..Config::default()
        };
        let err = app(config).expect_err("startup stops");
        assert!(
            format!("{err:#}").contains("no/such/prices.toml"),
            "{err:#}"
        );
    }
}
