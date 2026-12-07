//! Logging: which lines get written.

use anyhow::Context;
use tracing_subscriber::EnvFilter;

/// What the gateway logs when `RUST_LOG` is unset: Gatekeeper's own lines
/// and the request log. sqlx and every other crate stay quiet.
pub const GATEWAY_LOG_DEFAULT: &str = "gatekeeper=info,tower_http=info";

/// What the keys CLI logs when `RUST_LOG` is unset: warnings and errors from
/// any crate. It reads `DATABASE_URL`, so the directive below matters to it
/// as much as to the gateway (review change 2).
pub const CLI_LOG_DEFAULT: &str = "warn";

/// Always added after `RUST_LOG`. sqlx-postgres's options module logs an
/// unrecognised `DATABASE_URL` parameter with its value, and a malformed
/// `~/.pgpass` line with its password, both at WARN (sqlx-postgres 0.9.1,
/// `options/parse.rs:106` and `options/pgpass.rs:125`). EnvFilter applies the
/// most specific directive that matches, and a later directive replaces an
/// earlier one for the same target, so `RUST_LOG=trace`, `sqlx=trace` or
/// `sqlx_postgres::options=trace` cannot turn them back on. A `RUST_LOG`
/// that names a module inside it (`sqlx_postgres::options::parse=warn`) is
/// more specific still, and would.
const SECRET_BEARING: &str = "sqlx_postgres::options=off";

/// The log filter: `RUST_LOG` when it is set, `default` otherwise, and the
/// secret-bearing sqlx lines switched off after either. Every program built
/// from this crate gets its filter here, so none can miss the directive.
pub fn log_filter(rust_log: Option<&str>, default: &str) -> anyhow::Result<EnvFilter> {
    let filter = match rust_log {
        Some(directives) => {
            EnvFilter::try_new(directives).context("RUST_LOG is not a valid log filter")?
        }
        None => EnvFilter::try_new(default).context("the default log filter does not parse")?,
    };
    let secret_bearing = SECRET_BEARING
        .parse()
        .context("the built-in sqlx directive does not parse")?;
    Ok(filter.add_directive(secret_bearing))
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        str::FromStr,
        sync::{Arc, Mutex},
    };

    use sqlx::postgres::PgConnectOptions;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    /// Everything a test subscriber writes, kept for the test to read.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .expect("no writer panicked")
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Captured {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// What gets logged under `filter` while sqlx parses a URL whose
    /// unrecognised parameter carries `marker`.
    fn logged_while_parsing(filter: EnvFilter, marker: &str) -> String {
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(captured.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let url = format!("postgres://u:p@h/db?not_a_param={marker}");
            PgConnectOptions::from_str(&url).expect("sqlx ignores an unknown parameter");
        });
        let bytes = captured.0.lock().expect("no writer panicked").clone();
        String::from_utf8(bytes).expect("log lines are UTF-8")
    }

    #[test]
    fn sqlx_url_parameter_values_never_reach_the_log() {
        let marker = "marker-not-a-secret-5b81";
        // The control half (review change 3): with a plain trace filter the
        // marker must appear, which proves the capture works and that the
        // parse reaches sqlx's warning. Without it, an absent marker below
        // would prove nothing.
        let control = logged_while_parsing(EnvFilter::new("trace"), marker);
        assert!(
            control.contains(marker),
            "the control half logs it: {control:?}"
        );
        // The real filter, from the broad RUST_LOG values an operator might
        // set, and from none, under the gateway's default and the CLI's,
        // which lets every WARN through (review change 2).
        for default in [GATEWAY_LOG_DEFAULT, CLI_LOG_DEFAULT] {
            for rust_log in [
                Some("trace"),
                Some("sqlx=trace"),
                Some("sqlx_postgres=trace"),
                Some("sqlx_postgres::options=trace"),
                None,
            ] {
                let filter = log_filter(rust_log, default).expect("a valid filter");
                let logged = logged_while_parsing(filter, marker);
                assert!(
                    !logged.contains(marker),
                    "default {default:?}, RUST_LOG={rust_log:?}: {logged:?}"
                );
            }
        }
    }

    #[test]
    fn an_invalid_rust_log_is_refused() {
        let err =
            log_filter(Some("gatekeeper=loud"), GATEWAY_LOG_DEFAULT).expect_err("not a level");
        assert_eq!(err.to_string(), "RUST_LOG is not a valid log filter");
    }
}
