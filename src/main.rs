//! The `gatekeeper` binary: read settings, start logging, serve.

use std::io::IsTerminal;

use anyhow::Context;
use gatekeeper::config::Config;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

const DEFAULT_LOG_FILTER: &str = "gatekeeper=info,tower_http=info";

fn main() -> anyhow::Result<()> {
    // `.env` is read before the Tokio runtime starts its worker threads:
    // changing environment variables while other threads run is unsafe,
    // which is why Rust 2024 marks `std::env::set_var` as `unsafe`.
    load_dotenv()?;
    init_tracing()?;
    run()
}

/// `#[tokio::main]` turns this `async fn` into a plain `fn` that builds the
/// multi-threaded Tokio runtime and blocks on the body until it returns.
#[tokio::main]
async fn run() -> anyhow::Result<()> {
    let mut config = Config::load().context("invalid configuration")?;
    let addr = config.listen_addr;
    // Bound before the gateway is built, so it knows the port it really
    // serves on (port 0 picks one): the Host guard accepts only that port.
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("could not listen on {addr}"))?;
    let bound = listener.local_addr()?;
    config.listen_addr = bound;
    let app = gatekeeper::app(config).context("could not build the gateway")?;
    tracing::info!(addr = %bound, "listening");
    axum::serve(listener, app).await.context("server error")
}

/// Loads `.env` when there is one. Variables already set win.
fn load_dotenv() -> anyhow::Result<()> {
    match dotenvy::dotenv() {
        Ok(_) => Ok(()),
        Err(err) if err.not_found() => Ok(()),
        Err(dotenvy::Error::Io(err)) => Err(err).context("could not read .env"),
        // A parse error quotes the offending line, which may hold a secret.
        Err(_) => {
            anyhow::bail!("could not parse .env (the line is not shown: it may hold a secret)")
        }
    }
}

fn init_tracing() -> anyhow::Result<()> {
    let filter = match std::env::var("RUST_LOG") {
        Ok(directives) => {
            EnvFilter::try_new(directives).context("RUST_LOG is not a valid log filter")?
        }
        Err(_) => EnvFilter::new(DEFAULT_LOG_FILTER),
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        // Colours in a terminal, plain text when piped to a file or CI log.
        .with_ansi(std::io::stdout().is_terminal())
        .init();
    Ok(())
}
