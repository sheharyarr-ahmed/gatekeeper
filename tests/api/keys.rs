//! Teams and API keys in Postgres (Rule 2): only a key's SHA-256 and its
//! display prefix are stored. No assertion message formats a key.

use gatekeeper::keys::{self, KeysError, Limits, Revoked};
use secrecy::ExposeSecret;
use sqlx::PgPool;
use uuid::Uuid;

use crate::helpers::{START_THE_STACK, migrated_test_db, unique};

/// An id no team or key has.
const UNKNOWN_ID: Uuid = Uuid::from_u128(0x5e1f_0000_0000_4000_8000_0000_0000_0001);

/// A new team with a name no other test or run uses, and its id.
async fn new_team(db: &PgPool) -> (String, Uuid) {
    let name = unique("team");
    let id = keys::create_team(db, &name)
        .await
        .unwrap_or_else(|err| panic!("could not make a team: {err}. {START_THE_STACK}"));
    (name, id)
}

/// The SQLSTATE code of a database error.
fn code(err: &sqlx::Error) -> Option<String> {
    Some(err.as_database_error()?.code()?.into_owned())
}

/// The key's `revoked_at`, as text.
async fn revoked_at(db: &PgPool, id: Uuid) -> Option<String> {
    sqlx::query_scalar("SELECT revoked_at::text FROM api_keys WHERE id = $1")
        .bind(id)
        .fetch_one(db)
        .await
        .expect("read revoked_at")
}

#[tokio::test]
async fn a_created_key_is_stored_as_its_hash_only() {
    let db = migrated_test_db().await;
    let (team, team_id) = new_team(&db).await;

    let created = keys::create_key(&db, &team, Limits::default())
        .await
        .expect("the key is made");

    let key = created.key.expose_secret();
    assert!(keys::is_well_formed(key), "the new key has the key format");
    let (stored_hash, prefix, row): (Vec<u8>, String, String) =
        sqlx::query_as("SELECT key_hash, prefix, api_keys::text FROM api_keys WHERE id = $1")
            .bind(created.id)
            .fetch_one(&db)
            .await
            .expect("read the key's row");
    assert!(
        stored_hash == keys::hash(key),
        "the stored hash is the SHA-256 of the key"
    );
    assert_eq!(prefix.len(), 8);
    assert!(key.starts_with(&prefix), "the prefix starts the key");
    assert_eq!(prefix, created.display_prefix);
    assert!(!row.contains(key), "the row holds the key");
    assert!(
        !row.contains(&key[8..]),
        "the row holds the secret part of the key"
    );
    // The lookup the gateway makes finds it by its hash alone.
    let found = keys::find_by_hash(&db, &keys::hash(key))
        .await
        .expect("look the key up")
        .expect("the key is found by its hash");
    assert_eq!(
        (found.id, found.team_id, found.revoked),
        (created.id, team_id, false)
    );
    assert_eq!((found.per_minute, found.burst), (None, None));
}

#[tokio::test]
async fn revoke_sets_revoked_at_and_a_second_revoke_changes_nothing() {
    let db = migrated_test_db().await;
    let (team, _) = new_team(&db).await;
    let created = keys::create_key(&db, &team, Limits::default())
        .await
        .expect("the key is made");
    assert_eq!(revoked_at(&db, created.id).await, None);

    let first = keys::revoke(&db, created.id).await.expect("revoke");

    assert_eq!(first, Revoked::Now);
    let at = revoked_at(&db, created.id)
        .await
        .expect("revoked_at is set");
    let found = keys::find_by_hash(&db, &keys::hash(created.key.expose_secret()))
        .await
        .expect("look the key up")
        .expect("a revoked key is still found");
    assert!(found.revoked, "the lookup sees the revoke at once");

    let second = keys::revoke(&db, created.id).await.expect("revoke again");

    assert_eq!(second, Revoked::Already { at: at.clone() });
    assert_eq!(
        revoked_at(&db, created.id).await,
        Some(at),
        "revoked_at is left alone"
    );
    let unknown = keys::revoke(&db, UNKNOWN_ID).await;
    assert!(
        matches!(unknown, Err(KeysError::UnknownKey(id)) if id == UNKNOWN_ID),
        "{unknown:?}"
    );
}

#[tokio::test]
async fn a_key_for_an_unknown_team_is_refused() {
    let db = migrated_test_db().await;
    let team = unique("no-such-team");

    let err = keys::create_key(&db, &team, Limits::default())
        .await
        .expect_err("no team, no key");

    assert!(
        matches!(err, KeysError::UnknownTeam(ref name) if *name == team),
        "{err}"
    );
    let teams: i64 = sqlx::query_scalar("SELECT count(*) FROM teams WHERE name = $1")
        .bind(&team)
        .fetch_one(&db)
        .await
        .expect("count the teams");
    assert_eq!(teams, 0, "a typo never makes a team");
}

#[tokio::test]
async fn team_names_are_unique_and_lower_case() {
    let db = migrated_test_db().await;
    let (team, _) = new_team(&db).await;

    let taken = keys::create_team(&db, &team).await.expect_err("taken");

    assert!(
        matches!(taken, KeysError::TeamExists(ref name) if *name == team),
        "{taken}"
    );
    let too_long = "a".repeat(64);
    for bad in [
        "Acme",
        "-acme",
        "acme_corp",
        "acme corp",
        "",
        too_long.as_str(),
    ] {
        let err = keys::create_team(&db, bad)
            .await
            .expect_err("not a team name");
        assert!(matches!(err, KeysError::InvalidTeamName), "{bad:?}: {err}");
    }
    // The table refuses such a name too, whatever path tries to store it.
    let upper = unique("team").to_uppercase();
    let refused = sqlx::query("INSERT INTO teams (name) VALUES ($1)")
        .bind(&upper)
        .execute(&db)
        .await
        .expect_err("the table's check refuses upper case");
    assert_eq!(code(&refused).as_deref(), Some("23514"));
}

#[tokio::test]
async fn usage_rows_must_name_a_real_team_and_key() {
    let db = migrated_test_db().await;
    let (team, team_id) = new_team(&db).await;
    let key_id = keys::create_key(&db, &team, Limits::default())
        .await
        .expect("the key is made")
        .id;
    let insert = |team_id: Option<Uuid>, key_id: Option<Uuid>| {
        let db = db.clone();
        async move {
            sqlx::query(
                "INSERT INTO usage_events (team_id, key_id, provider, model, streamed, outcome, latency_ms)
                 VALUES ($1, $2, 'openai', $3, false, 'completed', 0)",
            )
            .bind(team_id)
            .bind(key_id)
            .bind(unique("model"))
            .execute(&db)
            .await
        }
    };

    for (team_id, key_id, expected) in [
        (Some(UNKNOWN_ID), Some(key_id), "23503"),
        (Some(team_id), Some(UNKNOWN_ID), "23503"),
        (Some(team_id), None, "23514"),
        (None, Some(key_id), "23514"),
    ] {
        let err = insert(team_id, key_id)
            .await
            .expect_err("the row is refused");
        assert_eq!(
            code(&err).as_deref(),
            Some(expected),
            "team {team_id:?}, key {key_id:?}"
        );
    }

    // Control: a real team with its key, and neither (rows from before S2).
    insert(Some(team_id), Some(key_id))
        .await
        .expect("a real team and key");
    insert(None, None).await.expect("neither");
}
