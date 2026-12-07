//! Settings, read once at startup from the environment.
//!
//! Every field has a default that matches `deploy/docker-compose.yml`, so a
//! local run needs no `.env`. `GATEKEEPER_*` variables override the defaults;
//! the two connection URLs keep the names other tools use (`DATABASE_URL`,
//! `REDIS_URL`).

use std::{env, net::SocketAddr, path::PathBuf, time::Duration};

use anyhow::bail;
use figment::{Figment, providers::Env};
use secrecy::SecretString;
use serde::{Deserialize, Deserializer, de};

use crate::ratelimit;

#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    /// `GATEKEEPER_LISTEN_ADDR`. Loopback by default: the provider routes
    /// accept only a loopback `Host`, and the allowed-hosts setting a
    /// deployed gateway needs is not built yet.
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
    /// `GATEKEEPER_ANTHROPIC_BASE_URL`: where Anthropic calls go. Tests point
    /// it at a wiremock server.
    pub anthropic_base_url: String,
    /// `GATEKEEPER_ANTHROPIC_API_KEY`, read like the OpenAI key. Unset or
    /// blank means the Anthropic route answers 503 `provider_not_configured`.
    #[serde(skip)]
    pub anthropic_api_key: Option<SecretString>,
    /// `GATEKEEPER_ANTHROPIC_WORKSPACE_ID`: sent as `anthropic-workspace-id`
    /// when set. Only an organization-scoped key needs it. Read like the keys,
    /// as an opaque string where blank means unset.
    #[serde(skip)]
    pub anthropic_workspace_id: Option<String>,
    /// `GATEKEEPER_UPSTREAM_FIRST_BYTE_TIMEOUT_SECS`: from sending a request
    /// to the first bytes of the reply's body. For a whole reply that is in
    /// effect the whole reply, which providers send in one piece.
    #[serde(
        rename = "upstream_first_byte_timeout_secs",
        deserialize_with = "whole_seconds"
    )]
    pub upstream_first_byte_timeout: Duration,
    /// `GATEKEEPER_UPSTREAM_IDLE_TIMEOUT_SECS`: the longest silence between
    /// two chunks of a reply, after the first. Nothing caps a whole reply.
    #[serde(
        rename = "upstream_idle_timeout_secs",
        deserialize_with = "whole_seconds"
    )]
    pub upstream_idle_timeout: Duration,
    /// `GATEKEEPER_OPENAI_MAX_BODY_MIB`: the largest request body the OpenAI
    /// route accepts, in MiB. OpenAI documents "512 MB total payload per
    /// request"; counted in MiB, Gatekeeper never refuses a body OpenAI takes.
    #[serde(deserialize_with = "at_least_one")]
    pub openai_max_body_mib: u32,
    /// `GATEKEEPER_ANTHROPIC_MAX_BODY_MIB`: the same for the Anthropic route.
    /// Anthropic documents 128 MB for the Messages API.
    #[serde(deserialize_with = "at_least_one")]
    pub anthropic_max_body_mib: u32,
    /// `GATEKEEPER_PRICES_FILE`: the dated price table, relative to the
    /// working directory (the repo root under `cargo run` and `cargo test`).
    /// Missing or invalid, it stops startup.
    pub prices_file: PathBuf,
    /// `GATEKEEPER_RATE_LIMIT_PER_MINUTE`: requests a minute for a key
    /// without a limit of its own, 1 to 60,000,000.
    #[serde(deserialize_with = "per_minute")]
    pub rate_limit_per_minute: u32,
    /// `GATEKEEPER_RATE_LIMIT_BURST`: how many requests such a key can send
    /// at once, 1 to 1,000,000.
    #[serde(deserialize_with = "burst")]
    pub rate_limit_burst: u32,
    /// `GATEKEEPER_REDIS_PREFIX`: put in front of every Redis key the gateway
    /// writes. Lanes set their own.
    pub redis_prefix: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 8088)),
            database_url: "postgres://gatekeeper:gatekeeper@127.0.0.1:5432/gatekeeper".into(),
            redis_url: "redis://127.0.0.1:6379".into(),
            openai_base_url: "https://api.openai.com".into(),
            openai_api_key: None,
            anthropic_base_url: "https://api.anthropic.com".into(),
            anthropic_api_key: None,
            anthropic_workspace_id: None,
            // The official OpenAI and Anthropic Python SDKs wait 600 s for
            // each read (httpx's read timeout is a wait between chunks) and
            // never cap the whole exchange. Matching them, Gatekeeper never
            // cuts a reply an SDK would still be waiting for.
            upstream_first_byte_timeout: Duration::from_secs(600),
            upstream_idle_timeout: Duration::from_secs(600),
            openai_max_body_mib: 512,
            anthropic_max_body_mib: 128,
            prices_file: PathBuf::from("config/prices.toml"),
            // A key on the default can send 10 at once, then one a second.
            rate_limit_per_minute: 60,
            rate_limit_burst: 10,
            redis_prefix: "gatekeeper:".into(),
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
            // one), and the provider keys never pass through figment.
            .merge(Env::prefixed("GATEKEEPER_").ignore(&[
                "DATABASE_URL",
                "REDIS_URL",
                "OPENAI_API_KEY",
                "ANTHROPIC_API_KEY",
                "ANTHROPIC_WORKSPACE_ID",
            ]))
            .extract()?;
        config.openai_api_key = opaque_env("GATEKEEPER_OPENAI_API_KEY")?.map(SecretString::from);
        config.anthropic_api_key =
            opaque_env("GATEKEEPER_ANTHROPIC_API_KEY")?.map(SecretString::from);
        config.anthropic_workspace_id = opaque_env("GATEKEEPER_ANTHROPIC_WORKSPACE_ID")?;
        Ok(config)
    }
}

/// `DATABASE_URL` alone, for the keys CLI: its value when it is set, as for
/// the gateway, and the compose default otherwise. The CLI reads no other
/// setting, so a broken gateway setting cannot stop it, and it never reads
/// a provider key, the price file or Redis.
pub fn database_url() -> anyhow::Result<SecretString> {
    match env::var("DATABASE_URL") {
        Ok(url) => Ok(url.into()),
        Err(env::VarError::NotPresent) => Ok(Config::default().database_url),
        // `VarError`'s own message would print the raw value.
        Err(env::VarError::NotUnicode(_)) => bail!("DATABASE_URL is not valid UTF-8"),
    }
}

/// The variable `name` as an opaque string; blank counts as unset. No error
/// from here includes the value.
fn opaque_env(name: &str) -> anyhow::Result<Option<String>> {
    match env::var(name) {
        Ok(value) if value.trim().is_empty() => Ok(None),
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        // `VarError`'s own message would print the raw value.
        Err(env::VarError::NotUnicode(_)) => bail!("{name} is not valid UTF-8"),
    }
}

fn whole_seconds<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    match u64::deserialize(deserializer)? {
        0 => Err(de::Error::custom("must be at least 1 second")),
        secs => Ok(Duration::from_secs(secs)),
    }
}

fn at_least_one<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    match u32::deserialize(deserializer)? {
        0 => Err(de::Error::custom("must be at least 1")),
        value => Ok(value),
    }
}

fn per_minute<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    from_one_to(deserializer, ratelimit::MAX_PER_MINUTE)
}

fn burst<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    from_one_to(deserializer, ratelimit::MAX_BURST)
}

fn from_one_to<'de, D: Deserializer<'de>>(deserializer: D, max: u32) -> Result<u32, D::Error> {
    match u32::deserialize(deserializer)? {
        value if (1..=max).contains(&value) => Ok(value),
        _ => Err(de::Error::custom(format_args!("must be 1 to {max}"))),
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
            assert_eq!(config.anthropic_base_url, "https://api.anthropic.com");
            assert!(config.anthropic_api_key.is_none());
            assert!(config.anthropic_workspace_id.is_none());
            assert_eq!(config.upstream_first_byte_timeout, Duration::from_secs(600));
            assert_eq!(config.upstream_idle_timeout, Duration::from_secs(600));
            assert_eq!(config.prices_file, PathBuf::from("config/prices.toml"));
            Ok(())
        });
    }

    #[test]
    fn the_cli_reads_database_url_alone() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            // A setting the gateway refuses does not stop the CLI's reader.
            jail.set_env("GATEKEEPER_LISTEN_ADDR", "not-an-address");
            assert!(Config::load().is_err(), "the gateway refuses the setting");
            assert_eq!(
                database_url().expect("the default").expose_secret(),
                Config::default().database_url.expose_secret()
            );
            jail.set_env("DATABASE_URL", "postgres://cli@127.0.0.1:5432/other");
            assert_eq!(
                database_url().expect("the setting").expose_secret(),
                "postgres://cli@127.0.0.1:5432/other"
            );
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
    fn prices_file_comes_from_its_setting() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("GATEKEEPER_PRICES_FILE", "/etc/gatekeeper/prices.toml");
            let config = Config::load().expect("config loads");
            assert_eq!(
                config.prices_file,
                PathBuf::from("/etc/gatekeeper/prices.toml")
            );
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
    fn anthropic_key_and_workspace_id_are_opaque_and_blank_means_unset() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            // Through figment both would become numbers.
            jail.set_env("GATEKEEPER_ANTHROPIC_API_KEY", "12345");
            jail.set_env("GATEKEEPER_ANTHROPIC_WORKSPACE_ID", "67890");
            let config = Config::load().expect("config loads");
            let key = config.anthropic_api_key.expect("the key is set");
            assert_eq!(key.expose_secret(), "12345");
            assert_eq!(config.anthropic_workspace_id.as_deref(), Some("67890"));
            for blank in ["", "   "] {
                jail.set_env("GATEKEEPER_ANTHROPIC_API_KEY", blank);
                jail.set_env("GATEKEEPER_ANTHROPIC_WORKSPACE_ID", blank);
                let config = Config::load().expect("config loads");
                assert!(config.anthropic_api_key.is_none(), "{blank:?}");
                assert!(config.anthropic_workspace_id.is_none(), "{blank:?}");
            }
            Ok(())
        });
    }

    #[test]
    fn first_byte_and_idle_timeouts_come_in_whole_seconds_and_reject_zero() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("GATEKEEPER_UPSTREAM_FIRST_BYTE_TIMEOUT_SECS", "30");
            jail.set_env("GATEKEEPER_UPSTREAM_IDLE_TIMEOUT_SECS", "45");
            let config = Config::load().expect("config loads");
            assert_eq!(config.upstream_first_byte_timeout, Duration::from_secs(30));
            assert_eq!(config.upstream_idle_timeout, Duration::from_secs(45));
            for name in [
                "GATEKEEPER_UPSTREAM_FIRST_BYTE_TIMEOUT_SECS",
                "GATEKEEPER_UPSTREAM_IDLE_TIMEOUT_SECS",
            ] {
                jail.set_env(name, "0");
                assert!(Config::load().is_err(), "{name}=0");
                jail.set_env(name, "1.5");
                assert!(Config::load().is_err(), "{name}=1.5");
                jail.set_env(name, "30");
            }
            Ok(())
        });
    }

    #[test]
    fn body_limits_default_to_the_providers_documented_maximums() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            let config = Config::load().expect("defaults load");
            assert_eq!(config.openai_max_body_mib, 512);
            assert_eq!(config.anthropic_max_body_mib, 128);
            Ok(())
        });
    }

    #[test]
    fn body_limits_come_in_whole_mib_and_reject_zero() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("GATEKEEPER_OPENAI_MAX_BODY_MIB", "1");
            let config = Config::load().expect("config loads");
            assert_eq!(config.openai_max_body_mib, 1);
            jail.set_env("GATEKEEPER_OPENAI_MAX_BODY_MIB", "0");
            assert!(Config::load().is_err());
            jail.set_env("GATEKEEPER_OPENAI_MAX_BODY_MIB", "1");
            jail.set_env("GATEKEEPER_ANTHROPIC_MAX_BODY_MIB", "2");
            let config = Config::load().expect("config loads");
            assert_eq!(config.anthropic_max_body_mib, 2);
            jail.set_env("GATEKEEPER_ANTHROPIC_MAX_BODY_MIB", "0");
            assert!(Config::load().is_err());
            Ok(())
        });
    }

    #[test]
    fn rate_limit_settings_default_to_60_a_minute_with_a_burst_of_10() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            let config = Config::load().expect("defaults load");
            assert_eq!(config.rate_limit_per_minute, 60);
            assert_eq!(config.rate_limit_burst, 10);
            assert_eq!(config.redis_prefix, "gatekeeper:");
            Ok(())
        });
    }

    #[test]
    fn rate_limit_settings_come_from_their_variables() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            jail.set_env("GATEKEEPER_RATE_LIMIT_PER_MINUTE", "600");
            jail.set_env("GATEKEEPER_RATE_LIMIT_BURST", "20");
            jail.set_env("GATEKEEPER_REDIS_PREFIX", "lane-a:");
            let config = Config::load().expect("config loads");
            assert_eq!(config.rate_limit_per_minute, 600);
            assert_eq!(config.rate_limit_burst, 20);
            assert_eq!(config.redis_prefix, "lane-a:");
            Ok(())
        });
    }

    #[test]
    fn rate_limits_reject_zero_and_out_of_range_values() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            for (name, highest, above) in [
                ("GATEKEEPER_RATE_LIMIT_PER_MINUTE", "60000000", "60000001"),
                ("GATEKEEPER_RATE_LIMIT_BURST", "1000000", "1000001"),
            ] {
                jail.set_env(name, "1");
                assert!(Config::load().is_ok(), "{name} at 1");
                jail.set_env(name, highest);
                assert!(Config::load().is_ok(), "{name} at its highest");
                for refused in ["0", above, "-1"] {
                    jail.set_env(name, refused);
                    assert!(Config::load().is_err(), "{name} at {refused}");
                }
                jail.set_env(name, "1");
            }
            Ok(())
        });
    }

    #[test]
    fn debug_output_hides_secrets() {
        let config = Config {
            openai_api_key: Some("sk-test-hidden".into()),
            anthropic_api_key: Some("sk-ant-test-hidden".into()),
            ..Config::default()
        };
        let printed = format!("{config:?}");
        assert!(!printed.contains("sk-test-hidden"), "{printed}");
        assert!(!printed.contains("sk-ant-test-hidden"), "{printed}");
        assert!(!printed.contains("gatekeeper:gatekeeper"), "{printed}");
        assert!(!printed.contains("redis://"), "{printed}");
    }
}
