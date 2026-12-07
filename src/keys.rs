//! Gatekeeper API keys: their format, how one is made and hashed, and every
//! SQL statement on `teams` and `api_keys`. A key is shown once, when it is
//! made, and the database keeps only its SHA-256 (Rule 2).

use rand::{
    distr::{Alphanumeric, SampleString},
    rand_core::UnwrapErr,
    rngs::SysRng,
};
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

/// What every key starts with: it tells a Gatekeeper key from a provider
/// key at a glance, for people and for secret scanners.
pub const KEY_PREFIX: &str = "gk_";

/// Letters and digits after the prefix: 43 × log2(62) is 256 bits. No `-`
/// or `_`, so a double click selects the whole key.
const RANDOM_CHARS: usize = 43;

/// A key's length: `gk_` and 43 characters.
pub const KEY_LEN: usize = KEY_PREFIX.len() + RANDOM_CHARS;

/// How much of a key `keys list` shows: `gk_` and 5 random characters. The
/// other 38 (226 bits) stay secret.
const DISPLAY_PREFIX_LEN: usize = 8;

/// SQLSTATE codes the commands below turn into their own errors.
const UNIQUE_VIOLATION: &str = "23505";
const CHECK_VIOLATION: &str = "23514";

/// A new key, read straight from the operating system's random source
/// (`getentropy` on macOS, `getrandom` on Linux), the choice rand's own docs
/// call conservative for passwords. `Alphanumeric` draws each character by
/// rejection, so all 62 are equally likely. If the source fails, this
/// panics before anything is stored.
pub fn generate() -> SecretString {
    let random = Alphanumeric.sample_string(&mut UnwrapErr(SysRng), RANDOM_CHARS);
    format!("{KEY_PREFIX}{random}").into()
}

/// True when `value` has a key's shape: `gk_` and 43 ASCII letters or
/// digits. Anything else is refused without a database read.
pub fn is_well_formed(value: &str) -> bool {
    value.strip_prefix(KEY_PREFIX).is_some_and(|random| {
        random.len() == RANDOM_CHARS && random.bytes().all(|byte| byte.is_ascii_alphanumeric())
    })
}

/// The SHA-256 of the whole key, `gk_` included: what `api_keys.key_hash`
/// holds.
pub fn hash(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

/// The key's first 8 characters, which `keys list` shows. Empty for a value
/// too short to be a key.
pub fn display_prefix(key: &str) -> &str {
    key.get(..DISPLAY_PREFIX_LEN).unwrap_or_default()
}

/// True when `name` can be a team's name: 1 to 63 lower-case letters, digits
/// and hyphens, not starting with a hyphen. The `teams` table checks the
/// same rule; it is checked here first so that a name is only ever printed
/// once it has passed.
pub fn is_valid_team_name(name: &str) -> bool {
    let lower_or_digit = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let mut bytes = name.bytes();
    name.len() <= 63
        && bytes.next().is_some_and(lower_or_digit)
        && bytes.all(|byte| lower_or_digit(byte) || byte == b'-')
}

/// Why a team or key command failed. No message holds a key, and a team
/// name appears only once it is known to be valid.
#[derive(Debug, thiserror::Error)]
pub enum KeysError {
    #[error(
        "a team name is 1 to 63 lower-case letters, digits and hyphens, and does not start with a hyphen"
    )]
    InvalidTeamName,
    #[error("a team named {0} already exists")]
    TeamExists(String),
    #[error("there is no team named {0}")]
    UnknownTeam(String),
    #[error("a per-minute limit is 1 to 60000000, and a burst is 1 to 1000000")]
    InvalidLimits,
    #[error("there is no key with the id {0}")]
    UnknownKey(Uuid),
    #[error("the database refused the command or did not answer")]
    Database(#[from] sqlx::Error),
}

/// The SQLSTATE code of a database error, if `err` is one.
fn sqlstate(err: &sqlx::Error) -> Option<String> {
    Some(err.as_database_error()?.code()?.into_owned())
}

/// Makes a team. Its name must pass [`is_valid_team_name`] and be new.
pub async fn create_team(db: &PgPool, name: &str) -> Result<Uuid, KeysError> {
    if !is_valid_team_name(name) {
        return Err(KeysError::InvalidTeamName);
    }
    sqlx::query_scalar!("INSERT INTO teams (name) VALUES ($1) RETURNING id", name)
        .fetch_one(db)
        .await
        .map_err(|err| match sqlstate(&err).as_deref() {
            Some(UNIQUE_VIOLATION) => KeysError::TeamExists(name.to_owned()),
            _ => KeysError::Database(err),
        })
}

/// A team, as `teams list` shows it.
#[derive(Debug)]
pub struct Team {
    pub id: Uuid,
    pub name: String,
    /// Its keys that are not revoked.
    pub active_keys: i64,
    pub created_at: String,
}

/// Every team, by name.
pub async fn list_teams(db: &PgPool) -> Result<Vec<Team>, KeysError> {
    let teams = sqlx::query_as!(
        Team,
        r#"SELECT t.id, t.name,
                  count(k.id) FILTER (WHERE k.revoked_at IS NULL) AS "active_keys!",
                  t.created_at::text AS "created_at!"
           FROM teams t
           LEFT JOIN api_keys k ON k.team_id = t.id
           GROUP BY t.id
           ORDER BY t.name"#
    )
    .fetch_all(db)
    .await?;
    Ok(teams)
}

/// A key's own limits. `None` means the gateway's configured default.
#[derive(Clone, Copy, Debug, Default)]
pub struct Limits {
    pub per_minute: Option<i32>,
    pub burst: Option<i32>,
}

/// A key just made. `key` is its only copy: the database keeps its hash.
#[derive(Debug)]
pub struct CreatedKey {
    pub id: Uuid,
    pub key: SecretString,
    pub display_prefix: String,
}

/// Makes a key for the team named `team`, which must exist, so a typo never
/// makes a team.
pub async fn create_key(db: &PgPool, team: &str, limits: Limits) -> Result<CreatedKey, KeysError> {
    if !is_valid_team_name(team) {
        return Err(KeysError::InvalidTeamName);
    }
    let key = generate();
    let key_hash = hash(key.expose_secret());
    let prefix = display_prefix(key.expose_secret()).to_owned();
    // One statement finds the team and stores the key: no team, no row.
    let id = sqlx::query_scalar!(
        "INSERT INTO api_keys (team_id, key_hash, prefix, rate_limit_per_minute, rate_limit_burst)
         SELECT id, $2, $3, $4, $5 FROM teams WHERE name = $1
         RETURNING id",
        team,
        &key_hash[..],
        prefix.as_str(),
        limits.per_minute,
        limits.burst,
    )
    .fetch_optional(db)
    .await
    .map_err(|err| match sqlstate(&err).as_deref() {
        // The hash and the prefix always pass their checks; the limits may not.
        Some(CHECK_VIOLATION) => KeysError::InvalidLimits,
        _ => KeysError::Database(err),
    })?
    .ok_or_else(|| KeysError::UnknownTeam(team.to_owned()))?;
    Ok(CreatedKey {
        id,
        key,
        display_prefix: prefix,
    })
}

/// A key, as `keys list` shows it: never the key, never its hash.
#[derive(Debug)]
pub struct KeyListing {
    pub id: Uuid,
    pub team: String,
    pub display_prefix: String,
    pub per_minute: Option<i32>,
    pub burst: Option<i32>,
    pub created_at: String,
    pub revoked_at: Option<String>,
}

/// Every key, or only the keys of the team named `team`, oldest first.
pub async fn list_keys(db: &PgPool, team: Option<&str>) -> Result<Vec<KeyListing>, KeysError> {
    let keys = sqlx::query_as!(
        KeyListing,
        r#"SELECT k.id, t.name AS team, k.prefix AS display_prefix,
                  k.rate_limit_per_minute AS per_minute, k.rate_limit_burst AS burst,
                  k.created_at::text AS "created_at!", k.revoked_at::text AS revoked_at
           FROM api_keys k
           JOIN teams t ON t.id = k.team_id
           WHERE $1::text IS NULL OR t.name = $1
           ORDER BY k.created_at, k.id"#,
        team
    )
    .fetch_all(db)
    .await?;
    Ok(keys)
}

/// What [`revoke`] did.
#[derive(Debug, PartialEq)]
pub enum Revoked {
    /// The key was active and is revoked from now on.
    Now,
    /// The key had been revoked already, at `at`; nothing changed.
    Already { at: String },
}

/// Revokes the key with the id `id`. Nothing caches keys, so the next
/// request with it is refused.
pub async fn revoke(db: &PgPool, id: Uuid) -> Result<Revoked, KeysError> {
    let revoked = sqlx::query_scalar!(
        "UPDATE api_keys SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL RETURNING id",
        id
    )
    .fetch_optional(db)
    .await?;
    if revoked.is_some() {
        return Ok(Revoked::Now);
    }
    // Nothing changed: the key was revoked before, or there is no such key.
    // A key is never un-revoked, so a row found here has a time.
    let at = sqlx::query_scalar!(
        r#"SELECT revoked_at::text AS "revoked_at!" FROM api_keys WHERE id = $1"#,
        id
    )
    .fetch_optional(db)
    .await?;
    at.map(|at| Revoked::Already { at })
        .ok_or(KeysError::UnknownKey(id))
}

/// What the gateway needs to know about a key: whose it is, its own limits,
/// and whether it was revoked.
#[derive(Debug)]
pub struct KeyRecord {
    pub id: Uuid,
    pub team_id: Uuid,
    pub per_minute: Option<i32>,
    pub burst: Option<i32>,
    pub revoked: bool,
}

/// The key whose SHA-256 is `key_hash`, if there is one: one read on the
/// unique index.
pub async fn find_by_hash(
    db: &PgPool,
    key_hash: &[u8; 32],
) -> Result<Option<KeyRecord>, sqlx::Error> {
    sqlx::query_as!(
        KeyRecord,
        r#"SELECT id, team_id,
                  rate_limit_per_minute AS per_minute, rate_limit_burst AS burst,
                  revoked_at IS NOT NULL AS "revoked!"
           FROM api_keys
           WHERE key_hash = $1"#,
        &key_hash[..]
    )
    .fetch_optional(db)
    .await
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// A made-up value in the key's shape, for the tests that need a fixed
    /// one. It is not a key anyone holds.
    const MADE_UP: &str = "gk_madeUpForTheTestsOnly0000000000000000000000";

    #[test]
    fn a_new_key_is_gk_and_43_letters_or_digits() {
        let key = generate();
        let key = key.expose_secret();
        assert_eq!(key.len(), 46);
        assert!(key.starts_with("gk_"));
        assert!(key[3..].bytes().all(|byte| byte.is_ascii_alphanumeric()));
    }

    #[test]
    fn new_keys_never_repeat() {
        let keys: HashSet<String> = (0..1000)
            .map(|_| generate().expose_secret().to_owned())
            .collect();
        assert_eq!(keys.len(), 1000);
    }

    #[test]
    fn the_hash_is_sha256_of_the_whole_key() {
        // Worked out with `printf %s <MADE_UP> | shasum -a 256` when this
        // test was written.
        let expected = "9813ffc038c0b7cb9fb017b256935d18a844a78ab8aa78287f99e980b8b7d63a";
        let digest: String = hash(MADE_UP)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(digest, expected);
    }

    #[test]
    fn the_display_prefix_is_the_first_8_characters() {
        assert_eq!(display_prefix(MADE_UP), "gk_madeU");
        let key = generate();
        let key = key.expose_secret();
        assert!(key.starts_with(display_prefix(key)));
        assert_eq!(display_prefix(key).len(), 8);
    }

    #[test]
    fn only_gk_and_43_letters_or_digits_pass_the_format_check() {
        assert!(is_well_formed(MADE_UP));
        assert!(is_well_formed(generate().expose_secret()));
        let random = "a".repeat(43);
        for bad in [
            format!("sk_{random}"),
            format!("GK_{random}"),
            format!("gk_{}", &random[..42]),
            format!("gk_{random}a"),
            format!("gk_{}-", &random[..42]),
            format!("gk_{} ", &random[..42]),
            // 46 bytes, but `é` is two of them.
            format!("gk_{}é", &random[..41]),
            String::new(),
        ] {
            assert!(
                !is_well_formed(&bad),
                "a value of {} bytes passed",
                bad.len()
            );
        }
    }
}
