//! The `gatekeeper` binary. With no command it reads its settings, starts
//! logging and serves; with a command it runs that command of the keys CLI.

use std::io::{self, IsTerminal};

use anyhow::Context;
use clap::Parser;
use gatekeeper::{
    cli::{self, Cli, Command},
    config::Config,
    telemetry::{CLI_LOG_DEFAULT, GATEWAY_LOG_DEFAULT, log_filter},
};
use tokio::net::TcpListener;
use tracing_subscriber::{EnvFilter, fmt::MakeWriter};

fn main() -> anyhow::Result<()> {
    // `.env` is read before the Tokio runtime starts its worker threads:
    // changing environment variables while other threads run is unsafe,
    // which is why Rust 2024 marks `std::env::set_var` as `unsafe`.
    load_dotenv()?;
    let cli = Cli::parse();
    let rust_log = std::env::var("RUST_LOG").ok();
    match cli.command {
        // No command: serve, logging to stdout.
        None => {
            let filter = log_filter(rust_log.as_deref(), GATEWAY_LOG_DEFAULT)?;
            init_tracing(filter, io::stdout, io::stdout().is_terminal());
            serve()
        }
        // A command logs to stderr, so that its stdout carries only data: a
        // log line there would end up inside a captured key.
        Some(command) => {
            let filter = log_filter(rust_log.as_deref(), CLI_LOG_DEFAULT)?;
            init_tracing(filter, io::stderr, io::stderr().is_terminal());
            run_command(command)
        }
    }
}

/// `#[tokio::main]` turns this `async fn` into a plain `fn` that builds the
/// multi-threaded Tokio runtime and blocks on the body until it returns.
#[tokio::main]
async fn serve() -> anyhow::Result<()> {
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

/// A command does one thing at a time, so one thread is enough.
#[tokio::main(flavor = "current_thread")]
async fn run_command(command: Command) -> anyhow::Result<()> {
    cli::run(command).await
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

/// Writes log lines that pass `filter` to `writer`, in colour only when it
/// is a terminal.
fn init_tracing<W>(filter: EnvFilter, writer: W, ansi: bool)
where
    W: for<'w> MakeWriter<'w> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(writer)
        .with_ansi(ansi)
        .init();
}
