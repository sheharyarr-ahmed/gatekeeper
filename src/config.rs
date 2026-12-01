//! Settings, read once at startup from the environment.
//!
//! Every field has a default that matches `deploy/docker-compose.yml`, so a
//! local run needs no `.env`. `GATEKEEPER_*` variables override the defaults;
//! the two connection URLs keep the names other tools use (`DATABASE_URL`,
//! `REDIS_URL`).

use std::{env, net::SocketAddr, time::Duration};

use anyhow::bail;
use figment::{Figment, providers::Env};
use secrecy::SecretString;
use serde::{Deserialize, Deserializer, de};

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
    /// `GATEKEEPER_OPENAI_BASE_URL`: where OpenAI calls go. Tests point it at
    /// a wiremock server.
    pub openai_base_url: String,
    /// `GATEKEEPER_OPENAI_API_KEY`. Unset or blank means the OpenAI route
    /// answers 503 `provider_not_configured`. Read straight from the
    /// environment, not through figment: figment turns number-like values
    /// into numbers, and a type error would print the value.
    #[serde(skip)]
    pub openai_api_key: Option<SecretString>,
    /// `GATEKEEPER_UPSTREAM_TIMEOUT_SECS`: the whole upstream exchange, from
    /// connecting to the last byte of the reply. 600 s, as in the official
    /// OpenAI and Anthropic Python SDKs.
    #[serde(rename = "upstream_timeout_secs", deserialize_with = "whole_seconds")]
    pub upstream_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 8088)),
            database_url: "postgres://gatekeeper:gatekeeper@127.0.0.1:5432/gatekeeper".into(),
            redis_url: "redis://127.0.0.1:6379".into(),
            openai_base_url: "https://api.openai.com".into(),
            openai_api_key: None,
            upstream_timeout: Duration::from_secs(600),
        }
    }
}

impl Config {
    /// The defaults above, overridden by the environment.
    /// Startup code, so the error is `anyhow` (CLAUDE.md conventions).
    pub fn load() -> anyhow::Result<Self> {
        let mut config: Self = Figment::new()
            .merge(Env::raw().only(&["DATABASE_URL", "REDIS_URL"]))
            // One name per setting (GATEKEEPER_DATABASE_URL is not a second
            // one), and the provider key never passes through figment.
            .merge(Env::prefixed("GATEKEEPER_").ignore(&[
                "DATABASE_URL",
                "REDIS_URL",
                "OPENAI_API_KEY",
            ]))
            .extract()?;
        config.openai_api_key = openai_api_key()?;
        Ok(config)
    }
}

/// `GATEKEEPER_OPENAI_API_KEY` as an opaque string; blank counts as unset.
/// No error from here includes the value.
fn openai_api_key() -> anyhow::Result<Option<SecretString>> {
    match env::var("GATEKEEPER_OPENAI_API_KEY") {
        Ok(key) if key.trim().is_empty() => Ok(None),
        Ok(key) => Ok(Some(key.into())),
        Err(env::VarError::NotPresent) => Ok(None),
        // `VarError`'s own message would print the raw value.
        Err(env::VarError::NotUnicode(_)) => {
            bail!("GATEKEEPER_OPENAI_API_KEY is not valid UTF-8")
        }
    }
}

fn whole_seconds<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    match u64::deserialize(deserializer)? {
        0 => Err(de::Error::custom("must be at least 1 second")),
        secs => Ok(Duration::from_secs(secs)),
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
            assert_eq!(config.openai_base_url, "https://api.openai.com");
            assert!(config.openai_api_key.is_none());
            assert_eq!(config.upstream_timeout, Duration::from_secs(600));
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
    fn empty_openai_key_counts_as_unset() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("GATEKEEPER_OPENAI_API_KEY", "");
            assert!(
                Config::load()
                    .expect("config loads")
                    .openai_api_key
                    .is_none()
            );
            jail.set_env("GATEKEEPER_OPENAI_API_KEY", "   ");
            assert!(
                Config::load()
                    .expect("config loads")
                    .openai_api_key
                    .is_none()
            );
            Ok(())
        });
    }

    #[test]
    fn openai_key_is_read_as_an_opaque_string() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            // Through figment this would become a number and fail to load.
            jail.set_env("GATEKEEPER_OPENAI_API_KEY", "12345");
            let config = Config::load().expect("config loads");
            let key = config.openai_api_key.expect("the key is set");
            assert_eq!(key.expose_secret(), "12345");
            Ok(())
        });
    }

    #[test]
    fn upstream_timeout_comes_in_whole_seconds_and_rejects_zero() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("GATEKEEPER_UPSTREAM_TIMEOUT_SECS", "30");
            let config = Config::load().expect("config loads");
            assert_eq!(config.upstream_timeout, Duration::from_secs(30));
            jail.set_env("GATEKEEPER_UPSTREAM_TIMEOUT_SECS", "0");
            assert!(Config::load().is_err());
            Ok(())
        });
    }

    #[test]
    fn debug_output_hides_secrets() {
        let config = Config {
            openai_api_key: Some("sk-test-hidden".into()),
            ..Config::default()
        };
        let printed = format!("{config:?}");
        assert!(!printed.contains("sk-test-hidden"), "{printed}");
        assert!(!printed.contains("gatekeeper:gatekeeper"), "{printed}");
        assert!(!printed.contains("redis://"), "{printed}");
    }
}
