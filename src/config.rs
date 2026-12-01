//! Settings, read once at startup from the environment.
//!
//! Every field has a default, so a local run needs no `.env`.
//! `GATEKEEPER_*` variables override the defaults.

use std::net::SocketAddr;

use figment::{Figment, providers::Env};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    /// `GATEKEEPER_LISTEN_ADDR`. Loopback by default: until API keys exist
    /// (S2), anyone who can reach the gateway spends the server's provider key.
    pub listen_addr: SocketAddr,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 8088)),
        }
    }
}

impl Config {
    /// The defaults above, overridden by any `GATEKEEPER_*` variables.
    /// Startup code, so the error is `anyhow` (CLAUDE.md conventions).
    pub fn load() -> anyhow::Result<Self> {
        Ok(Figment::new()
            .merge(Env::prefixed("GATEKEEPER_"))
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

    use super::*;

    #[test]
    fn defaults_apply_with_empty_env() {
        Jail::expect_with(|jail| {
            jail.clear_env();
            let config = Config::load().expect("defaults load");
            assert_eq!(config.listen_addr, SocketAddr::from(([127, 0, 0, 1], 8088)));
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
}
