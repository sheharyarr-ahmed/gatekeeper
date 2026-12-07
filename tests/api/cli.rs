//! The keys CLI, run as the built binary: what each command prints, on which
//! stream, and what it changes in Postgres. No assertion message formats a
//! key, or the CLI's output, which could hold one.

use std::process::{Command, Output};

use gatekeeper::{
    config::Config,
    keys::{self, Limits},
};
use secrecy::ExposeSecret;
use sqlx::AssertSqlSafe;
use uuid::Uuid;

use crate::helpers::{closed_port, fresh_db, migrated_test_db, pool_for, test_db, unique};

/// The compose database's URL, which the binary gets as `DATABASE_URL`.
fn compose_url() -> String {
    Config::default().database_url.expose_secret().to_owned()
}

/// Runs the built binary with `args`, from the crate root, in an environment
/// cleared of everything but `env` and both base URLs at a closed local port:
/// the CLI never reads them, but every run of the binary points them at a
/// local address (O14).
async fn gatekeeper(args: &[&str], env: &[(&str, &str)]) -> Output {
    let closed = format!("http://127.0.0.1:{}", closed_port().await);
    Command::new(env!("CARGO_BIN_EXE_gatekeeper"))
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env_clear()
        .env("GATEKEEPER_OPENAI_BASE_URL", &closed)
        .env("GATEKEEPER_ANTHROPIC_BASE_URL", &closed)
        .envs(env.iter().copied())
        .output()
        .expect("the binary runs")
}

/// A stream the CLI wrote, as text.
fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("the CLI writes UTF-8")
}

/// What an assertion message may say about a run: its exit code and the
/// size of each stream, never their contents.
fn shape(output: &Output) -> String {
    format!(
        "exit {:?}, {} bytes on stdout, {} on stderr",
        output.status.code(),
        output.stdout.len(),
        output.stderr.len()
    )
}

#[tokio::test]
async fn keys_create_prints_only_the_key_on_stdout() {
    let db = migrated_test_db().await;
    let team = unique("team");
    let team_id = keys::create_team(&db, &team).await.expect("make the team");

    let output = gatekeeper(
        &[
            "keys",
            "create",
            "--team",
            &team,
            "--per-minute",
            "600",
            "--burst",
            "20",
        ],
        &[("DATABASE_URL", &compose_url())],
    )
    .await;

    assert!(output.status.success(), "{}", shape(&output));
    let key = text(&output.stdout)
        .strip_suffix('\n')
        .expect("stdout ends its line");
    assert!(!key.contains('\n'), "stdout is one line");
    assert!(
        keys::is_well_formed(key),
        "stdout is a key and nothing else"
    );
    let found = keys::find_by_hash(&db, &keys::hash(key))
        .await
        .expect("look the key up")
        .expect("the stored hash is the printed key's");
    assert_eq!(found.team_id, team_id);
    assert_eq!((found.per_minute, found.burst), (Some(600), Some(20)));
    let stderr = text(&output.stderr);
    assert!(
        stderr.contains(&found.id.to_string()),
        "stderr names the key's id"
    );
    let prefix = keys::display_prefix(key);
    assert!(stderr.contains(prefix), "stderr names the display prefix");
    assert!(stderr.contains(&team), "stderr names the team");
    assert!(
        !stderr.contains(&key[prefix.len()..]),
        "stderr holds the secret part of the key"
    );
}

#[tokio::test]
async fn keys_list_shows_the_prefix_and_never_the_key() {
    let db = migrated_test_db().await;
    let team = unique("team");
    keys::create_team(&db, &team).await.expect("make the team");
    let created = keys::create_key(&db, &team, Limits::default())
        .await
        .expect("make the key");
    let key = created.key.expose_secret();

    let output = gatekeeper(
        &["keys", "list", "--team", &team],
        &[("DATABASE_URL", &compose_url())],
    )
    .await;

    assert!(output.status.success(), "{}", shape(&output));
    let stdout = text(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 1, "one line for the team's one key");
    let fields: Vec<&str> = lines[0].split('\t').collect();
    assert_eq!(fields.len(), 7, "id, team, prefix, limits, created, state");
    assert_eq!(fields[0], created.id.to_string());
    assert_eq!(fields[1], team);
    assert!(
        fields[2] == created.display_prefix,
        "the third field is the display prefix"
    );
    assert_eq!(fields[3..5], ["default", "default"], "no limits of its own");
    assert_eq!(fields[6], "active");
    let secret_part = &key[created.display_prefix.len()..];
    assert!(!stdout.contains(secret_part), "the list holds the key");
    let hash: String = keys::hash(key)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert!(!stdout.contains(&hash), "the list holds the key's hash");
}

#[tokio::test]
async fn keys_revoke_marks_the_key_revoked() {
    let db = migrated_test_db().await;
    let team = unique("team");
    keys::create_team(&db, &team).await.expect("make the team");
    let created = keys::create_key(&db, &team, Limits::default())
        .await
        .expect("make the key");
    let id = created.id.to_string();
    let url = compose_url();
    let env = [("DATABASE_URL", url.as_str())];

    let first = gatekeeper(&["keys", "revoke", &id], &env).await;

    assert!(first.status.success(), "{}", shape(&first));
    assert!(first.stdout.is_empty(), "stdout stays empty");
    assert!(
        text(&first.stderr).lines().any(|line| line == "revoked"),
        "stderr says revoked"
    );
    let found = keys::find_by_hash(&db, &keys::hash(created.key.expose_secret()))
        .await
        .expect("look the key up")
        .expect("a revoked key is still found");
    assert!(found.revoked, "the key is revoked");

    // A second revoke reports the first and changes nothing.
    let second = gatekeeper(&["keys", "revoke", &id], &env).await;

    assert!(second.status.success(), "{}", shape(&second));
    assert!(
        text(&second.stderr)
            .lines()
            .any(|line| line.starts_with("already revoked at ")),
        "stderr says when it was revoked"
    );
}

#[tokio::test]
async fn revoking_an_unknown_key_exits_1() {
    let output = gatekeeper(
        &["keys", "revoke", &Uuid::nil().to_string()],
        &[("DATABASE_URL", &compose_url())],
    )
    .await;

    assert_eq!(output.status.code(), Some(1), "{}", shape(&output));
    assert!(output.stdout.is_empty(), "stdout stays empty");
    assert!(
        text(&output.stderr).contains("there is no key with the id"),
        "stderr says there is no such key"
    );
}

#[tokio::test]
async fn teams_create_refuses_a_duplicate() {
    let db = migrated_test_db().await;
    let team = unique("team");
    let url = compose_url();
    let env = [("DATABASE_URL", url.as_str())];

    let first = gatekeeper(&["teams", "create", &team], &env).await;

    assert!(first.status.success(), "{}", shape(&first));
    let id: Uuid = text(&first.stdout)
        .strip_suffix('\n')
        .and_then(|id| id.parse().ok())
        .expect("stdout is the team's id, on one line");
    let stored: Uuid = sqlx::query_scalar("SELECT id FROM teams WHERE name = $1")
        .bind(&team)
        .fetch_one(&db)
        .await
        .expect("the team is stored");
    assert_eq!(id, stored);
    let made = format!("made team {team}");
    assert!(
        text(&first.stderr).lines().any(|line| line == made),
        "stderr names the team"
    );

    let second = gatekeeper(&["teams", "create", &team], &env).await;

    assert_eq!(second.status.code(), Some(1), "{}", shape(&second));
    assert!(second.stdout.is_empty(), "stdout stays empty");
    assert!(
        text(&second.stderr).contains("already exists"),
        "stderr says the team exists"
    );
}

#[tokio::test]
async fn the_cli_needs_no_redis_provider_key_or_price_file() {
    let db = migrated_test_db().await;
    let team = unique("team");
    let team_id = keys::create_team(&db, &team).await.expect("make the team");
    let redis = format!("redis://127.0.0.1:{}", closed_port().await);

    // No provider key: the environment is cleared. Redis is a closed port,
    // the price file is not there, and the listen address is one the
    // gateway would refuse at startup.
    let output = gatekeeper(
        &["teams", "list"],
        &[
            ("DATABASE_URL", &compose_url()),
            ("REDIS_URL", &redis),
            (
                "GATEKEEPER_PRICES_FILE",
                "/nonexistent/gatekeeper/prices.toml",
            ),
            ("GATEKEEPER_LISTEN_ADDR", "not-an-address"),
        ],
    )
    .await;

    assert!(output.status.success(), "{}", shape(&output));
    let expected = format!("{team_id}\t{team}\t0\t");
    assert!(
        text(&output.stdout)
            .lines()
            .any(|line| line.starts_with(&expected)),
        "teams list prints the team: id, name, no active keys, created"
    );
}

#[tokio::test]
async fn the_cli_migrates_a_fresh_database() {
    let (name, url) = fresh_db().await;
    let team = unique("team");

    let output = gatekeeper(&["teams", "create", &team], &[("DATABASE_URL", &url)]).await;

    assert!(output.status.success(), "{}", shape(&output));
    let own = pool_for(&url);
    let applied: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations WHERE success")
        .fetch_one(&own)
        .await
        .expect("the migrations table exists");
    let shipped = i64::try_from(sqlx::migrate!().iter().count()).expect("a few migrations");
    assert_eq!(applied, shipped, "every migration ran");
    let teams: i64 = sqlx::query_scalar("SELECT count(*) FROM teams WHERE name = $1")
        .bind(&team)
        .fetch_one(&own)
        .await
        .expect("count the teams");
    assert_eq!(teams, 1);

    own.close().await;
    sqlx::query(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
        .execute(&test_db())
        .await
        .expect("drop the test database");
}

#[tokio::test]
async fn the_cli_never_logs_a_database_url_parameter() {
    // sqlx-postgres logs an unrecognised URL parameter with its value, at
    // WARN, the CLI's default level (review change 2).
    let marker = "marker-not-a-secret-c4d1";
    let url = format!("{}?not_a_param={marker}", compose_url());

    let quiet = gatekeeper(&["teams", "list"], &[("DATABASE_URL", &url)]).await;

    assert!(quiet.status.success(), "{}", shape(&quiet));
    assert!(
        !text(&quiet.stderr).contains(marker),
        "stderr holds the parameter's value"
    );
    // Control: a RUST_LOG naming the module that logs it is more specific
    // than the built-in directive, so the line comes back. That proves sqlx
    // logs it in this run and the test reads the CLI's log lines. It also
    // shows log lines go to stderr, never to the stdout a script captures.
    let control = gatekeeper(
        &["teams", "list"],
        &[
            ("DATABASE_URL", &url),
            ("RUST_LOG", "sqlx_postgres::options::parse=warn"),
        ],
    )
    .await;

    assert!(control.status.success(), "{}", shape(&control));
    assert!(
        text(&control.stderr).contains(marker),
        "control: the line reaches stderr"
    );
    assert!(
        !text(&control.stdout).contains(marker),
        "control: no log line on stdout"
    );
}
