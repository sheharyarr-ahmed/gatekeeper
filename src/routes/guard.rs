//! What every provider route checks before it reads the body, in order: the
//! O13 guards, then the Gatekeeper key, then that key's rate limit. A refused
//! request never reaches an upstream and never writes a usage row.
//!
//! The key is what stops a web page from spending: a page cannot add
//! `Authorization` or `x-api-key` without a CORS preflight, which the gateway
//! never grants, and after DNS rebinding it still has no key. The O13 guards
//! stay first, as defence in depth. They refuse the two kinds of request a
//! page can send without a preflight:
//! - a `Host` other than this gateway's own loopback name and port, which is
//!   what a page sends after DNS rebinding;
//! - a `content-type` other than `application/json`: a form or a fetch
//!   without a preflight can only send `text/plain`, a urlencoded form or
//!   multipart.

use std::{sync::Arc, time::Instant};

use axum::{
    extract::FromRequestParts,
    http::{
        HeaderValue,
        header::{CONTENT_TYPE, HOST},
        request::Parts,
        uri::Authority,
    },
};

use crate::{
    AppState,
    auth::{self, Caller},
    error::AppError,
};

/// Proof that a request passed the guards, carried a valid key, and was
/// within that key's rate limit. Each
/// provider handler takes it as its first argument, so it runs before the
/// body is read. The 405 fallback never runs it.
pub(crate) struct Guarded {
    /// When the guard ran: the request's arrival, before its body was read.
    /// The exchange's latency is timed from here.
    pub(crate) started: Instant,
    /// Whose key the request carried.
    pub(crate) caller: Caller,
}

impl FromRequestParts<Arc<AppState>> for Guarded {
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let started = Instant::now();
        let port = state.listen_port;
        // Only `Host` counts. After DNS rebinding the attacker's page is
        // same-origin, so it can set X-Forwarded-Host or Forwarded freely;
        // `Host` is the one header it cannot choose. Ready-made extractors
        // such as axum-extra's `Host` read those headers first.
        let mut hosts = parts.headers.get_all(HOST).iter();
        let host_ok = match (hosts.next(), hosts.next()) {
            (Some(host), None) => host_is_local(host, port),
            // Missing, or more than one (RFC 9112 §3.2 refuses both).
            _ => false,
        };
        // A request line in absolute form names a host as well. It must pass
        // the same check, so this can only refuse more.
        let target_ok = parts
            .uri
            .authority()
            .is_none_or(|authority| authority_is_local(authority, port));
        if !(host_ok && target_ok) {
            return Err(AppError::HostNotAllowed);
        }
        if !parts.headers.get(CONTENT_TYPE).is_some_and(is_json) {
            return Err(AppError::UnsupportedMediaType);
        }
        let caller = auth::check(&parts.headers, &state.db).await?;
        // After the key, so a request without a valid key takes no token.
        state.limiter.check(&caller).await?;
        Ok(Self { started, caller })
    }
}

/// True when the header names a loopback host on `port`.
fn host_is_local(value: &HeaderValue, port: u16) -> bool {
    Authority::try_from(value.as_bytes())
        .is_ok_and(|authority| authority_is_local(&authority, port))
}

/// True for `localhost` (any case), `127.0.0.1` or `[::1]` on `port`, with no
/// userinfo. No port means 80, the default for http.
fn authority_is_local(authority: &Authority, port: u16) -> bool {
    let host = authority.host();
    let loopback = host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]";
    loopback && !authority.as_str().contains('@') && authority.port_u16().unwrap_or(80) == port
}

/// True for `application/json` in any case, with or without parameters such
/// as `charset=utf-8`.
fn is_json(value: &HeaderValue) -> bool {
    value.to_str().is_ok_and(|value| {
        let media_type = value
            .split_once(';')
            .map_or(value, |(media_type, _)| media_type);
        media_type.trim().eq_ignore_ascii_case("application/json")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host(value: &str, port: u16) -> bool {
        host_is_local(&HeaderValue::from_str(value).expect("a valid header"), port)
    }

    fn json(value: &str) -> bool {
        is_json(&HeaderValue::from_str(value).expect("a valid header"))
    }

    #[test]
    fn loopback_names_on_the_gateway_port_pass() {
        for value in [
            "localhost:8088",
            "LocalHost:8088",
            "127.0.0.1:8088",
            "[::1]:8088",
        ] {
            assert!(host(value, 8088), "{value}");
        }
    }

    #[test]
    fn other_names_ports_and_shapes_are_refused() {
        for value in [
            "evil.example:8088",
            "localhost.evil.example:8088",
            "127.0.0.1.nip.io:8088",
            "localhost:8089",
            "127.0.0.1:80",
            "localhost",
            "127.0.0.2:8088",
            "0.0.0.0:8088",
            "[::2]:8088",
            "user@localhost:8088",
            "localhost:8088@evil.example",
            "localhost:8088/path",
            "localhost:99999",
            "",
        ] {
            assert!(!host(value, 8088), "{value}");
        }
    }

    #[test]
    fn a_host_without_a_port_means_port_80() {
        assert!(host("localhost", 80));
        assert!(!host("localhost", 8088));
    }

    #[test]
    fn only_application_json_passes_the_media_type_check() {
        for value in [
            "application/json",
            "application/json; charset=utf-8",
            "application/json;charset=UTF-8",
            "Application/JSON",
        ] {
            assert!(json(value), "{value}");
        }
        for value in [
            "text/plain",
            "text/plain;charset=UTF-8",
            "application/x-www-form-urlencoded",
            "multipart/form-data; boundary=x",
            "application/jsonp",
            "application/json-patch+json",
            "json",
            "",
        ] {
            assert!(!json(value), "{value}");
        }
    }
}
