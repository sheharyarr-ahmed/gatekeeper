//! The keys CLI: `gatekeeper teams …` and `gatekeeper keys …`, parsed with
//! clap's derive. With no command, `gatekeeper` serves, so `cargo run` is
//! unchanged.
//!
//! stdout carries only data, so `$(…)` captures exactly what a command
//! prints: a team's id, a new key, or the list lines. Notes go to stderr, and
//! so do log lines (`main.rs`).

use std::{
    ffi::OsStr,
    io::{self, IsTerminal, Write},
    time::Duration,
};

use anyhow::Context;
use clap::{Parser, Subcommand, builder::TypedValueParser, error::ErrorKind};
use secrecy::ExposeSecret;
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

use crate::{
    config,
    keys::{self, Limits, Revoked},
};

/// How long a command waits for Postgres. sqlx's default is 30 s, a long
/// time to stare at a terminal.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Gatekeeper: a gateway in front of the OpenAI and Anthropic APIs. With no
/// command it serves; the commands manage teams and their API keys.
#[derive(Debug, Parser)]
#[command(name = "gatekeeper", version)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Debug, PartialEq, Subcommand)]
pub enum Command {
    /// Make and list teams.
    #[command(subcommand)]
    Teams(TeamsCommand),
    /// Make, list and revoke API keys.
    #[command(subcommand)]
    Keys(KeysCommand),
}

#[derive(Debug, PartialEq, Subcommand)]
pub enum TeamsCommand {
    /// Make a team, and print its id.
    Create {
        /// 1 to 63 lower-case letters, digits and hyphens, not starting with
        /// a hyphen.
        name: String,
    },
    /// Print one line per team: id, name, active keys, created.
    List,
}

#[derive(Debug, PartialEq, Subcommand)]
pub enum KeysCommand {
    /// Make a key for a team, and print it.
    ///
    /// This is the key's only showing: Gatekeeper keeps its SHA-256, not the
    /// key. Printing to a terminal needs --show.
    Create {
        /// The team's name. The team must exist (`teams create`).
        #[arg(long)]
        team: String,
        /// The key's own limit, in requests per minute. Without it, the
        /// gateway's default applies.
        #[arg(long)]
        per_minute: Option<i32>,
        /// The key's own burst. Without it, the gateway's default applies.
        #[arg(long)]
        burst: Option<i32>,
        /// Print the key even when stdout is a terminal.
        #[arg(long)]
        show: bool,
    },
    /// Print one line per key, never the key itself.
    ///
    /// Each line holds, tab-separated: id, team, display prefix, per-minute
    /// limit, burst, created, and active or revoked.
    List {
        /// Only this team's keys.
        #[arg(long)]
        team: Option<String>,
    },
    /// Revoke a key, by the id `keys list` prints.
    Revoke {
        #[arg(value_name = "KEY_ID", value_parser = KeyId)]
        id: Uuid,
    },
}

/// Parses a key id, and refuses anything else without quoting it back.
/// clap's own parsers quote the value in their error, and the value most
/// likely to be pasted here by mistake is the key itself.
#[derive(Clone, Copy, Debug)]
struct KeyId;

impl TypedValueParser for KeyId {
    type Value = Uuid;

    fn parse_ref(
        &self,
        cmd: &clap::Command,
        _arg: Option<&clap::Arg>,
        value: &OsStr,
    ) -> Result<Uuid, clap::Error> {
        value
            .to_str()
            .and_then(|value| Uuid::try_parse(value).ok())
            .ok_or_else(|| {
                // `format` adds the usage and the --help hint, as clap's own
                // errors have; it needs a command of its own to build them.
                clap::Error::raw(
                    ErrorKind::ValueValidation,
                    "a key id is a UUID, as `keys list` prints it (the value given is not shown: it may be a key)",
                )
                .format(&mut cmd.clone())
            })
    }
}

/// Whether `keys create` may print the new key: not to a terminal, where it
/// would stay on screen and in the scrollback, unless `--show` asks for it.
fn may_print_key(stdout_is_terminal: bool, show: bool) -> bool {
    show || !stdout_is_terminal
}

/// Runs `command` against the database at `DATABASE_URL`. The migrations run
/// first, so a fresh database works without starting the gateway.
pub async fn run(command: Command) -> anyhow::Result<()> {
    // Checked before anything is made, or even connected to.
    if let Command::Keys(KeysCommand::Create { show, .. }) = &command
        && !may_print_key(io::stdout().is_terminal(), *show)
    {
        anyhow::bail!(
            "refusing to print a new key to a terminal: capture it, as in key=$(gatekeeper keys create …), or pass --show"
        );
    }
    let url = config::database_url()?;
    let db = PgPoolOptions::new()
        .acquire_timeout(CONNECT_TIMEOUT)
        .connect(url.expose_secret())
        .await
        .context("could not connect to the database at DATABASE_URL")?;
    sqlx::migrate!()
        .run(&db)
        .await
        .context("could not run the migrations")?;
    let result = execute(&db, command).await;
    db.close().await;
    result
}

async fn execute(db: &PgPool, command: Command) -> anyhow::Result<()> {
    let mut stdout = io::stdout();
    match command {
        Command::Teams(TeamsCommand::Create { name }) => {
            let id = keys::create_team(db, &name).await?;
            writeln!(stdout, "{id}")?;
            eprintln!("made team {name}");
        }
        Command::Teams(TeamsCommand::List) => {
            for team in keys::list_teams(db).await? {
                writeln!(
                    stdout,
                    "{}\t{}\t{}\t{}",
                    team.id, team.name, team.active_keys, team.created_at
                )?;
            }
        }
        Command::Keys(KeysCommand::Create {
            team,
            per_minute,
            burst,
            show: _,
        }) => {
            let created = keys::create_key(db, &team, Limits { per_minute, burst }).await?;
            let id = created.id;
            writeln!(stdout, "{}", created.key.expose_secret())
                .and_then(|()| stdout.flush())
                .with_context(|| {
                    format!("key {id} was made but could not be printed; revoke it with: gatekeeper keys revoke {id}")
                })?;
            eprintln!(
                "made key {id} for team {team}: prefix {}, per-minute {}, burst {}",
                created.display_prefix,
                limit(per_minute),
                limit(burst)
            );
            eprintln!(
                "the key is printed this once and not kept: Gatekeeper stores only its SHA-256"
            );
        }
        Command::Keys(KeysCommand::List { team }) => {
            for key in keys::list_keys(db, team.as_deref()).await? {
                let state = key
                    .revoked_at
                    .map_or_else(|| "active".to_owned(), |at| format!("revoked {at}"));
                writeln!(
                    stdout,
                    "{}\t{}\t{}\t{}\t{}\t{}\t{state}",
                    key.id,
                    key.team,
                    key.display_prefix,
                    limit(key.per_minute),
                    limit(key.burst),
                    key.created_at
                )?;
            }
        }
        Command::Keys(KeysCommand::Revoke { id }) => match keys::revoke(db, id).await? {
            Revoked::Now => eprintln!("revoked"),
            Revoked::Already { at } => eprintln!("already revoked at {at}"),
        },
    }
    Ok(())
}

/// A limit as the CLI prints it: the number, or `default` when the key has
/// none of its own.
fn limit(value: Option<i32>) -> String {
    value.map_or_else(|| "default".to_owned(), |value| value.to_string())
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn printing_a_key_to_a_terminal_needs_show() {
        assert!(!may_print_key(true, false), "a terminal, without --show");
        assert!(may_print_key(true, true), "a terminal, with --show");
        assert!(may_print_key(false, false), "a pipe or a file");
        assert!(may_print_key(false, true), "a pipe or a file, with --show");
    }

    #[test]
    fn the_command_line_reads_as_the_contract_says() {
        Cli::command().debug_assert();
        let parse = |args: &[&str]| {
            Cli::try_parse_from(args)
                .expect("a valid command line")
                .command
        };
        assert_eq!(parse(&["gatekeeper"]), None, "no command serves");
        assert_eq!(
            parse(&["gatekeeper", "keys", "create", "--team", "acme"]),
            Some(Command::Keys(KeysCommand::Create {
                team: "acme".into(),
                per_minute: None,
                burst: None,
                show: false
            }))
        );
        let with_limits = [
            "gatekeeper",
            "keys",
            "create",
            "--team",
            "acme",
            "--per-minute",
            "600",
            "--burst",
            "20",
            "--show",
        ];
        assert_eq!(
            parse(&with_limits),
            Some(Command::Keys(KeysCommand::Create {
                team: "acme".into(),
                per_minute: Some(600),
                burst: Some(20),
                show: true
            }))
        );
        let id = Uuid::from_u128(0x5e1f_0000_0000_4000_8000_0000_0000_0002);
        assert_eq!(
            parse(&["gatekeeper", "keys", "revoke", &id.to_string()]),
            Some(Command::Keys(KeysCommand::Revoke { id }))
        );
    }

    #[test]
    fn a_key_given_as_the_id_to_revoke_is_never_echoed() {
        let key = keys::generate();
        let key = key.expose_secret();

        let err = Cli::try_parse_from(["gatekeeper", "keys", "revoke", key])
            .expect_err("a key is not a key id");

        assert_eq!(err.kind(), ErrorKind::ValueValidation);
        assert_eq!(err.exit_code(), 2, "a usage error");
        assert!(!err.to_string().contains(key), "the error quotes the value");
        // Control: clap's own UUID parser does quote it, which is why `KeyId`
        // exists, and which shows the check above can see a quoted value.
        let plain = clap::Command::new("gatekeeper")
            .arg(clap::Arg::new("id").value_parser(clap::value_parser!(Uuid)));
        let quoted = plain
            .try_get_matches_from(["gatekeeper", key])
            .expect_err("a key is not a UUID");
        assert!(
            quoted.to_string().contains(key),
            "control: clap's own parser quotes the value"
        );
    }
}
