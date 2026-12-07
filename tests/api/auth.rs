//! Gatekeeper keys on the provider routes: which requests get 401 or 503,
//! that a refused request never reaches an upstream, and that a key never
//! does. No assertion message formats a key.

use std::time::Duration;

use gatekeeper::{config::Config, keys};
use reqwest::{RequestBuilder, Response, StatusCode};
use secrecy::ExposeSecret;
use sqlx::AssertSqlSafe;
use tokio::net::TcpListener;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

use crate::helpers::{
    TEST_PROVIDER_KEY, TestApp, closed_port, config_with_upstream, fresh_db, json_body, pool_for,
    raw_status, test_db, upstream_never_called,
};

const CHAT: &str = "/openai/v1/chat/completions";
const MESSAGES: &str = "/anthropic/v1/messages";
const VERSION: &str = "2026-10-21";
const CHAT_REQUEST: &str = r#"{"model":"test-gpt","messages":[{"role":"user","content":"Hi"}]}"#;
const MESSAGES_REQUEST: &str =
    r#"{"model":"test-claude","max_tokens":16,"messages":[{"role":"user","content":"Hi"}]}"#;

/// The challenge on `missing_api_key`, and on `invalid_api_key`.
const MISSING: &str = r#"Bearer realm="gatekeeper""#;
const INVALID: &str = r#"Bearer realm="gatekeeper", error="invalid_token""#;

/// Settings with both upstreams at `openai` and `anthropic`, each with the
/// made-up provider key.
fn both_upstreams(openai: &MockServer, anthropic: &MockServer) -> Config {
    Config {
        anthropic_base_url: anthropic.uri(),
        anthropic_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..config_with_upstream(openai)
    }
}

/// A gateway with a key, whose upstreams must never be called. Hold the
/// servers until the end: wiremock checks `expect(0)` when they drop.
async fn guarded() -> (TestApp, MockServer, MockServer) {
    let openai = upstream_never_called().await;
    let anthropic = upstream_never_called().await;
    let app = TestApp::spawn_with(both_upstreams(&openai, &anthropic)).await;
    (app, openai, anthropic)
}

/// An upstream that answers `calls` POSTs to `endpoint` with `{}`.
async fn upstream_answering(endpoint: &str, calls: u64) -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(endpoint))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
        .expect(calls)
        .mount(&upstream)
        .await;
    upstream
}

/// The route's test request from `client`, for the test to add headers to.
fn request(app: &TestApp, client: &reqwest::Client, route: &str) -> RequestBuilder {
    let body = if route == CHAT {
        CHAT_REQUEST
    } else {
        MESSAGES_REQUEST
    };
    client
        .post(app.url(route))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .body(body)
}

async fn send(request: RequestBuilder) -> Response {
    request.send().await.expect("send the request")
}

/// Asserts a 401 whose `type` is `kind`, with that type's challenge.
async fn assert_401(response: Response, kind: &str) {
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{kind}");
    let challenge = if kind == "missing_api_key" {
        MISSING
    } else {
        INVALID
    };
    assert_eq!(
        response
            .headers()
            .get("www-authenticate")
            .and_then(|value| value.to_str().ok()),
        Some(challenge),
        "{kind}"
    );
    assert_eq!(json_body(response).await["error"]["type"], kind);
}

/// True when `needle` occurs in `haystack`.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[tokio::test]
async fn a_request_without_a_key_gets_401_missing_api_key() {
    let (app, _openai, _anthropic) = guarded().await;

    for route in [CHAT, MESSAGES] {
        let response = send(request(&app, &app.keyless, route)).await;

        assert_401(response, "missing_api_key").await;
    }
}

#[tokio::test]
async fn an_unknown_key_gets_401_invalid_api_key() {
    let (app, _openai, _anthropic) = guarded().await;
    // In the key's format, but no database holds it.
    let unknown = keys::generate();

    for route in [CHAT, MESSAGES] {
        let response =
            send(request(&app, &app.keyless, route).bearer_auth(unknown.expose_secret())).await;

        assert_401(response, "invalid_api_key").await;
    }
}

#[tokio::test]
async fn a_revoked_key_gets_401_on_the_next_request() {
    let upstream = upstream_answering("/v1/chat/completions", 1).await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    let first = send(request(&app, &app.client, CHAT)).await;
    assert_eq!(first.status(), StatusCode::OK);

    keys::revoke(&test_db(), app.key().key_id)
        .await
        .expect("revoke the key");
    let second = send(request(&app, &app.client, CHAT)).await;

    // Nothing caches keys, so the revoke counts at once.
    assert_401(second, "invalid_api_key").await;
}

#[tokio::test]
async fn a_malformed_key_gets_401_without_a_database_read() {
    // The gateway's database is a closed port: a read would give 503.
    let upstream = upstream_never_called().await;
    let mut config = config_with_upstream(&upstream);
    config.database_url = format!(
        "postgres://gatekeeper:gatekeeper@127.0.0.1:{}/gatekeeper",
        closed_port().await
    )
    .into();
    let app = TestApp::spawn_without_key(config).await;
    let well_formed = keys::generate();
    let well_formed = well_formed.expose_secret();
    let too_short = &well_formed[..well_formed.len() - 1];
    let too_long = format!("{well_formed}0");
    let not_alphanumeric = format!("{}-", &well_formed[..well_formed.len() - 1]);

    for malformed in [
        "sk-proj-a-provider-key-sent-by-mistake",
        too_short,
        too_long.as_str(),
        not_alphanumeric.as_str(),
        "gk_",
    ] {
        let response = send(request(&app, &app.keyless, CHAT).bearer_auth(malformed)).await;

        assert_401(response, "invalid_api_key").await;
    }
    // Control: a key in the format does need the database, so it gets 503.
    let response = send(request(&app, &app.keyless, CHAT).bearer_auth(well_formed)).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn a_key_in_both_headers_gets_401() {
    let (app, _openai, _anthropic) = guarded().await;
    let key = app.key().value.expose_secret();

    for route in [CHAT, MESSAGES] {
        let response = send(
            request(&app, &app.keyless, route)
                .bearer_auth(key)
                .header("x-api-key", key),
        )
        .await;

        assert_401(response, "invalid_api_key").await;
    }
}

#[tokio::test]
async fn a_repeated_key_header_gets_401() {
    let (app, _openai, _anthropic) = guarded().await;
    let key = app.key().value.expose_secret();
    let bearer = format!("Bearer {key}");

    for (name, value) in [("authorization", bearer.as_str()), ("x-api-key", key)] {
        let response = send(
            request(&app, &app.keyless, CHAT)
                .header(name, value)
                .header(name, value),
        )
        .await;

        assert_401(response, "invalid_api_key").await;
    }
}

#[tokio::test]
async fn a_scheme_other_than_bearer_gets_401() {
    let (app, _openai, _anthropic) = guarded().await;
    let key = app.key().value.expose_secret();
    let basic = format!("Basic {key}");
    let token = format!("Token {key}");

    for value in [basic.as_str(), token.as_str(), key] {
        let response = send(request(&app, &app.keyless, CHAT).header("authorization", value)).await;

        assert_401(response, "invalid_api_key").await;
    }
}

#[tokio::test]
async fn the_key_works_in_x_api_key_and_in_any_case_of_bearer() {
    let upstream = upstream_answering("/v1/chat/completions", 4).await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    let key = app.key().value.expose_secret();
    let lower = format!("bearer {key}");
    let upper = format!("BEARER {key}");
    let spaces = format!("Bearer   {key}");
    let ways = [
        ("x-api-key", key),
        ("authorization", lower.as_str()),
        ("authorization", upper.as_str()),
        ("authorization", spaces.as_str()),
    ];

    for (index, (name, value)) in ways.into_iter().enumerate() {
        let response = send(request(&app, &app.keyless, CHAT).header(name, value)).await;

        assert_eq!(response.status(), StatusCode::OK, "way {index}");
    }
}

#[tokio::test]
async fn the_gatekeeper_key_never_reaches_the_upstream() {
    let openai = upstream_answering("/v1/chat/completions", 2).await;
    let anthropic = upstream_answering("/v1/messages", 2).await;
    let app = TestApp::spawn_with(both_upstreams(&openai, &anthropic)).await;
    let key = app.key().value.expose_secret();

    // Both routes, the key in each header.
    for route in [CHAT, MESSAGES] {
        let in_authorization = send(request(&app, &app.client, route)).await;
        assert_eq!(in_authorization.status(), StatusCode::OK, "{route}");
        let in_x_api_key = send(request(&app, &app.keyless, route).header("x-api-key", key)).await;
        assert_eq!(in_x_api_key.status(), StatusCode::OK, "{route}");
    }

    // The part after the display prefix: any copy of the key holds it.
    let secret_part = &key.as_bytes()[keys::display_prefix(key).len()..];
    for upstream in [&openai, &anthropic] {
        let received = upstream
            .received_requests()
            .await
            .expect("wiremock records requests");
        assert_eq!(received.len(), 2);
        for request in &received {
            for (name, value) in &request.headers {
                assert!(
                    !contains(value.as_bytes(), secret_part),
                    "the upstream's {name} header holds the key"
                );
            }
            assert!(
                !contains(&request.body, secret_part),
                "the upstream's body holds the key"
            );
        }
    }
}

#[tokio::test]
async fn the_key_check_answers_before_the_body_is_read() {
    let (app, _openai, _anthropic) = guarded().await;
    let port = app.addr.port();
    let unknown = keys::generate();
    let unknown_line = format!("authorization: Bearer {}\r\n", unknown.expose_secret());

    for route in [CHAT, MESSAGES] {
        // Each request announces a body it never sends: a gateway that read
        // the body first would wait for it, and raw_status's 3 s limit fails.
        let head = |key_line: &str| {
            format!(
                "POST {route} HTTP/1.1\r\nhost: localhost:{port}\r\ncontent-type: application/json\r\n{key_line}content-length: 1000000\r\nconnection: close\r\n\r\n"
            )
        };

        assert_eq!(raw_status(&app, &head("")).await, 401, "{route}, no key");
        assert_eq!(
            raw_status(&app, &head(&unknown_line)).await,
            401,
            "{route}, an unknown key"
        );
    }
}

#[tokio::test]
async fn a_postgres_that_never_answers_gives_503_within_the_bound() {
    // Takes connections and never says a word, where Postgres should be.
    let silent = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a free local port");
    let port = silent.local_addr().expect("read the bound address").port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = silent.accept().await {
            held.push(socket);
        }
    });
    let upstream = upstream_never_called().await;
    let mut config = config_with_upstream(&upstream);
    config.database_url =
        format!("postgres://gatekeeper:gatekeeper@127.0.0.1:{port}/gatekeeper").into();
    let app = TestApp::spawn_without_key(config).await;
    // In the key's format, so the gateway has to look it up.
    let key = keys::generate();

    let response = tokio::time::timeout(
        Duration::from_secs(3),
        send(request(&app, &app.keyless, CHAT).bearer_auth(key.expose_secret())),
    )
    .await
    .expect("an answer within 3 s");

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "key_check_unavailable"
    );
}

#[tokio::test]
async fn a_lookup_stuck_on_a_lock_gives_503_within_the_bound() {
    // The test above cannot tell the key check's 2 s bound from the pool's own
    // 2 s wait for a connection. Here Postgres answers at once, but an open
    // transaction holds the keys table, so only the key check's bound can end
    // the lookup. Its own database, so the lock holds up no other test.
    let (name, url) = fresh_db().await;
    let upstream = upstream_never_called().await;
    let mut config = config_with_upstream(&upstream);
    config.database_url = url.clone().into();
    let app = TestApp::spawn_with(config).await;
    let own = pool_for(&url);
    let mut lock = own.begin().await.expect("begin a transaction");
    sqlx::query("LOCK TABLE api_keys IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("lock the keys table");

    let answer = tokio::time::timeout(
        Duration::from_secs(3),
        send(request(&app, &app.client, CHAT)),
    )
    .await;
    // Cleaned up before the asserts, so a failure leaves no database behind.
    lock.rollback().await.expect("release the lock");
    own.close().await;
    sqlx::query(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
        .execute(&test_db())
        .await
        .expect("drop the test database");

    let response = answer.expect("an answer within 3 s");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "key_check_unavailable"
    );
}
