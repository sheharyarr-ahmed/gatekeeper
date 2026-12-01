//! Settings, read once at startup from the environment.
//!
//! Every field has a default that matches `deploy/docker-compose.yml`, so a
//! local run needs no `.env`. `GATEKEEPER_*` variables override the defaults;
//! the two connection URLs keep the names other tools use (`DATABASE_URL`,
//! `REDIS_URL`).

use std::net::SocketAddr;

use figment::{Figment, providers::Env};
use secrecy::SecretString;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    /// `GATEKEEPER_LISTEN_ADDR`. Loopback by default: until API keys exist
    /// (S2), anyone who can reach the gateway spends the server's provider key.
    pub listen_addr: SocketAddr,
    /// `DATABASE_URL`, the name sqlx's tooling reads. Secret: URLs can carry
    /// passwords, and `SecretString` never prints its value.
    pub database_url: SecretString,
    /// `REDIS_URL`. Secret for the same reason.
    pub redis_url: SecretString,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 8088)),
            database_url: "postgres://gatekeeper:gatekeeper@127.0.0.1:5432/gatekeeper".into(),
            redis_url: "redis://127.0.0.1:6379".into(),
        }
    }
}

impl Config {
    /// The defaults above, overridden by the environment.
    /// Startup code, so the error is `anyhow` (CLAUDE.md conventions).
    pub fn load() -> anyhow::Result<Self> {
        Ok(Figment::new()
            .merge(Env::raw().only(&["DATABASE_URL", "REDIS_URL"]))
            // One name per setting: GATEKEEPER_DATABASE_URL is not a second one.
            .merge(Env::prefixed("GATEKEEPER_").ignore(&["DATABASE_URL", "REDIS_URL"]))
            .extract()?)
    }
}

#[cfg(test)]
#[expect(
    clippy::result_large_err,
    reason = "figment::Jail requires its closures to return figment's own large error type"
)]
mod tests {
    use figment::Jail;
    use secrecy::ExposeSecret;

    use super::*;

    #[test]
    fn defaults_apply_with_empty_env() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            let config = Config::load().expect("defaults load");
            assert_eq!(config.listen_addr, SocketAddr::from(([127, 0, 0, 1], 8088)));
            assert_eq!(
                config.database_url.expose_secret(),
                "postgres://gatekeeper:gatekeeper@127.0.0.1:5432/gatekeeper"
            );
            assert_eq!(config.redis_url.expose_secret(), "redis://127.0.0.1:6379");
            Ok(())
        });
    }

    #[test]
    fn env_overrides_listen_addr() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("GATEKEEPER_LISTEN_ADDR", "127.0.0.1:8090");
            let config = Config::load().expect("config loads");
            assert_eq!(config.listen_addr, SocketAddr::from(([127, 0, 0, 1], 8090)));
            Ok(())
        });
    }

    #[test]
    fn connection_urls_come_from_their_standard_names() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("DATABASE_URL", "postgres://u:p@db.internal:5432/app");
            jail.set_env("REDIS_URL", "redis://cache.internal:6379");
            jail.set_env("GATEKEEPER_DATABASE_URL", "postgres://ignored");
            let config = Config::load().expect("config loads");
            assert_eq!(
                config.database_url.expose_secret(),
                "postgres://u:p@db.internal:5432/app"
            );
            assert_eq!(
                config.redis_url.expose_secret(),
                "redis://cache.internal:6379"
            );
            Ok(())
        });
    }

    #[test]
    fn debug_output_hides_connection_urls() {
        let printed = format!("{:?}", Config::default());
        assert!(!printed.contains("gatekeeper:gatekeeper"), "{printed}");
        assert!(!printed.contains("redis://"), "{printed}");
    }
}
