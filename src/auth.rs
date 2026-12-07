//! The Gatekeeper key on a provider route. It comes in exactly one header,
//! `Authorization: Bearer <key>` or `x-api-key: <key>`, is checked for the
//! key's format, and is looked up by its SHA-256 through `keys`. It never
//! reaches a log line, an error body, a usage row or an upstream (Rule 1).

use std::time::Duration;

use axum::http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{error::AppError, keys, usage::writer::error_kind};

/// How long the key lookup may take, getting a connection included, before
/// the request gets 503 `key_check_unavailable`.
const KEY_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// The header Anthropic's SDKs sent before they moved to Bearer, and that
/// Anthropic still documents as the fallback.
const X_API_KEY: &str = "x-api-key";

/// Who sent a request: the key's team, the key, and the key's own limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Caller {
    pub(crate) team_id: Uuid,
    pub(crate) key_id: Uuid,
    /// `None` means the gateway's default.
    pub(crate) per_minute: Option<i32>,
    /// `None` means the gateway's default.
    pub(crate) burst: Option<i32>,
}

/// A caller for unit tests that never reach the database.
#[cfg(test)]
pub(crate) const TEST_CALLER: Caller = Caller {
    team_id: Uuid::from_u128(0x7ea1),
    key_id: Uuid::from_u128(0x6e71),
    per_minute: None,
    burst: None,
};

/// Why a key was refused: the log line's `reason`. Each one is a 401.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    /// Neither header came.
    Missing,
    /// Not `Bearer <key>`, or not in the key's format.
    Malformed,
    /// No key has that hash.
    Unknown,
    Revoked,
    /// Both headers came.
    TwoHeaders,
    /// One header came more than once.
    Repeated,
}

impl Refusal {
    fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Malformed => "malformed",
            Self::Unknown => "unknown",
            Self::Revoked => "revoked",
            Self::TwoHeaders => "two_headers",
            Self::Repeated => "repeated",
        }
    }

    /// Only a request with no key header gets `missing_api_key`. Every other
    /// refusal looks the same, so a revoked key looks like a made-up one.
    fn error(self) -> AppError {
        match self {
            Self::Missing => AppError::MissingApiKey,
            _ => AppError::InvalidApiKey,
        }
    }
}

/// Checks the request's key, and gives the caller it belongs to. A value
/// not in the key's format is refused without a database read. Nothing
/// caches keys, so a revoke counts from the next request.
pub(crate) async fn check(headers: &HeaderMap, db: &PgPool) -> Result<Caller, AppError> {
    let key = presented_key(headers).map_err(|refusal| refused(refusal, None))?;
    let key_hash = keys::hash(key);
    let lookup = keys::find_by_hash(db, &key_hash);
    match tokio::time::timeout(KEY_CHECK_TIMEOUT, lookup).await {
        Ok(Ok(Some(record))) if record.revoked => Err(refused(Refusal::Revoked, Some(record.id))),
        Ok(Ok(Some(record))) => Ok(Caller {
            team_id: record.team_id,
            key_id: record.id,
            per_minute: record.per_minute,
            burst: record.burst,
        }),
        Ok(Ok(None)) => Err(refused(Refusal::Unknown, None)),
        Ok(Err(err)) => {
            // Only the kind and the SQLSTATE: never the error's message (O17).
            let (kind, code) = error_kind(&err);
            tracing::warn!(kind, code, "the API key check failed");
            Err(AppError::KeyCheckUnavailable)
        }
        Err(_) => {
            tracing::warn!(kind = "timed_out", "the API key check failed");
            Err(AppError::KeyCheckUnavailable)
        }
    }
}

/// Logs why a key was refused, with the key's id when it was revoked (ids
/// are not secret), and gives the 401 for it.
fn refused(refusal: Refusal, key_id: Option<Uuid>) -> AppError {
    tracing::info!(
        reason = refusal.as_str(),
        key_id = key_id.map(tracing::field::display),
        "API key refused"
    );
    refusal.error()
}

/// The key a request carries: from exactly one header, sent once, and in
/// the key's format.
fn presented_key(headers: &HeaderMap) -> Result<&str, Refusal> {
    let mut authorization = headers.get_all(AUTHORIZATION).iter();
    let mut x_api_key = headers.get_all(X_API_KEY).iter();
    let value = match (
        authorization.next(),
        authorization.next(),
        x_api_key.next(),
        x_api_key.next(),
    ) {
        (None, _, None, _) => return Err(Refusal::Missing),
        (Some(_), Some(_), _, _) | (_, _, Some(_), Some(_)) => return Err(Refusal::Repeated),
        (Some(_), None, Some(_), None) => return Err(Refusal::TwoHeaders),
        (Some(value), None, None, _) => bearer_token(value).ok_or(Refusal::Malformed)?,
        (None, _, Some(value), None) => value.to_str().map_err(|_| Refusal::Malformed)?,
    };
    if keys::is_well_formed(value) {
        Ok(value)
    } else {
        Err(Refusal::Malformed)
    }
}

/// The token in `Bearer <token>`: the scheme in any letter case (RFC 9110),
/// then one or more spaces (RFC 6750). `None` for any other scheme.
fn bearer_token(value: &HeaderValue) -> Option<&str> {
    let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then(|| token.trim_start_matches(' '))
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderName;

    use super::*;

    /// A key in the key's format that no database holds.
    const MADE_UP: &str = "gk_madeUpForTheTestsOnly0000000000000000000000";

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(
                HeaderName::from_bytes(name.as_bytes()).expect("a valid name"),
                HeaderValue::from_str(value).expect("a valid value"),
            );
        }
        headers
    }

    /// The refusal, or `None` when the key is presented. The key itself is
    /// never returned, so no assertion message can print it.
    fn refusal(pairs: &[(&str, &str)]) -> Option<Refusal> {
        presented_key(&headers(pairs)).err()
    }

    #[test]
    fn the_key_is_read_from_bearer_in_any_case_or_from_x_api_key() {
        let bearer = format!("Bearer {MADE_UP}");
        let lower = format!("bearer {MADE_UP}");
        let upper = format!("BEARER {MADE_UP}");
        let spaces = format!("Bearer   {MADE_UP}");
        for pairs in [
            [("authorization", bearer.as_str())],
            [("authorization", lower.as_str())],
            [("authorization", upper.as_str())],
            [("authorization", spaces.as_str())],
            [("x-api-key", MADE_UP)],
        ] {
            let map = headers(&pairs);
            let presented = presented_key(&map);
            assert!(
                presented.is_ok_and(|key| key == MADE_UP),
                "header {}",
                pairs[0].0
            );
        }
    }

    #[test]
    fn each_refusal_has_its_reason() {
        let bearer = format!("Bearer {MADE_UP}");
        let basic = format!("Basic {MADE_UP}");
        let token = format!("Token {MADE_UP}");
        let tab = format!("Bearer\t{MADE_UP}");
        let short = format!("Bearer {}", &MADE_UP[..45]);
        let long = format!("Bearer {MADE_UP}0");
        let cases: [(&[(&str, &str)], Refusal); 13] = [
            (&[], Refusal::Missing),
            (&[("x-other", MADE_UP)], Refusal::Missing),
            (
                &[("authorization", bearer.as_str()), ("x-api-key", MADE_UP)],
                Refusal::TwoHeaders,
            ),
            (
                &[
                    ("authorization", bearer.as_str()),
                    ("authorization", bearer.as_str()),
                ],
                Refusal::Repeated,
            ),
            (
                &[("x-api-key", MADE_UP), ("x-api-key", MADE_UP)],
                Refusal::Repeated,
            ),
            (&[("authorization", basic.as_str())], Refusal::Malformed),
            (&[("authorization", token.as_str())], Refusal::Malformed),
            (&[("authorization", MADE_UP)], Refusal::Malformed),
            (&[("authorization", tab.as_str())], Refusal::Malformed),
            (&[("authorization", "Bearer")], Refusal::Malformed),
            (&[("authorization", short.as_str())], Refusal::Malformed),
            (&[("authorization", long.as_str())], Refusal::Malformed),
            (
                &[("x-api-key", "sk-proj-a-provider-key-sent-by-mistake")],
                Refusal::Malformed,
            ),
        ];
        for (index, (pairs, expected)) in cases.into_iter().enumerate() {
            assert_eq!(refusal(pairs), Some(expected), "case {index}");
        }
    }

    #[test]
    fn only_a_missing_key_gets_missing_api_key() {
        assert!(matches!(Refusal::Missing.error(), AppError::MissingApiKey));
        for refusal in [
            Refusal::Malformed,
            Refusal::Unknown,
            Refusal::Revoked,
            Refusal::TwoHeaders,
            Refusal::Repeated,
        ] {
            assert!(
                matches!(refusal.error(), AppError::InvalidApiKey),
                "{}",
                refusal.as_str()
            );
        }
    }
}
