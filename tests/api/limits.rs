//! Rate limits on the provider routes: a token bucket per key, kept in
//! Redis (PLAN items 7 to 10). Every test makes its own key, so buckets
//! never collide. No assertion message formats a key.

use std::{sync::Arc, time::Duration};

use gatekeeper::{
    config::Config,
    keys::{self, Limits},
};
use redis::aio::MultiplexedConnection;
use reqwest::{Response, StatusCode};
use secrecy::{ExposeSecret, SecretString};
use tokio::{net::TcpListener, sync::Barrier, task::JoinSet};
use uuid::Uuid;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

use crate::helpers::{
    START_THE_STACK, TestApp, closed_port, config_with_upstream, json_body, raw_status, test_db,
    unique, upstream_never_called,
};

const CHAT: &str = "/openai/v1/chat/completions";
const MESSAGES: &str = "/anthropic/v1/messages";
const CHAT_REQUEST: &str = r#"{"model":"test-gpt","messages":[{"role":"user","content":"Hi"}]}"#;

/// A key of a new team in the test database, with `limits`, and its id.
async fn key_with(limits: Limits) -> (SecretString, Uuid) {
    let db = test_db();
    let team = unique("team");
    keys::create_team(&db, &team)
        .await
        .unwrap_or_else(|err| panic!("make a team: {err}. {START_THE_STACK}"));
    let created = keys::create_key(&db, &team, limits)
        .await
        .expect("make a key");
    (created.key, created.id)
}

/// An upstream that answers `calls` chat requests with `{}`.
async fn upstream_answering(calls: u64) -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
        .expect(calls)
        .mount(&upstream)
        .await;
    upstream
}

/// The chat request, sent with `key`.
async fn chat(app: &TestApp, key: &SecretString) -> Response {
    app.keyless
        .post(app.url(CHAT))
        .header("content-type", "application/json")
        .bearer_auth(key.expose_secret())
        .body(CHAT_REQUEST)
        .send()
        .await
        .expect("send the request")
}

/// The chat request with the harness's own key, answered within 3 s.
async fn chat_within_3s(app: &TestApp) -> Response {
    let request = app
        .client
        .post(app.url(CHAT))
        .header("content-type", "application/json")
        .body(CHAT_REQUEST)
        .send();
    tokio::time::timeout(Duration::from_secs(3), request)
        .await
        .expect("an answer within 3 s")
        .expect("send the request")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exactly_the_burst_passes_under_concurrent_requests() {
    let upstream = upstream_answering(5).await;
    let app = Arc::new(TestApp::spawn_with(config_with_upstream(&upstream)).await);
    // 5 a minute is a token every 12 s: only a burst that took 12 s could
    // let a sixth request through.
    let (key, _) = key_with(Limits {
        per_minute: Some(5),
        burst: Some(5),
    })
    .await;
    let key = Arc::new(key);
    let start = Arc::new(Barrier::new(20));
    let mut requests = JoinSet::new();
    for _ in 0..20 {
        let (app, key, start) = (Arc::clone(&app), Arc::clone(&key), Arc::clone(&start));
        requests.spawn(async move {
            start.wait().await;
            chat(&app, &key).await.status()
        });
    }

    let mut statuses = Vec::new();
    while let Some(status) = requests.join_next().await {
        statuses.push(status.expect("a request task"));
    }
    let count = |wanted| statuses.iter().filter(|status| **status == wanted).count();
    assert_eq!(
        (count(StatusCode::OK), count(StatusCode::TOO_MANY_REQUESTS)),
        (5, 15)
    );
}

#[tokio::test]
async fn a_429_carries_retry_after_and_waiting_that_long_is_enough() {
    let upstream = upstream_answering(2).await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    // 40 a minute and a burst of 1: a token every 1.5 s, so the wait right
    // after a request is just under 1.5 s, and rounding up must give 2.
    let (key, _) = key_with(Limits {
        per_minute: Some(40),
        burst: Some(1),
    })
    .await;

    assert_eq!(chat(&app, &key).await.status(), StatusCode::OK);
    let limited = chat(&app, &key).await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    let retry_after = limited
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .expect("a Retry-After in whole seconds");
    assert_eq!(retry_after, 2);
    let body = json_body(limited).await;
    assert_eq!(body["error"]["type"], "rate_limited");
    assert_eq!(
        body["error"]["message"],
        "this API key is over its rate limit; retry after 2 s"
    );

    tokio::time::sleep(Duration::from_secs(retry_after)).await;
    assert_eq!(chat(&app, &key).await.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_key_without_its_own_limit_uses_the_default() {
    let upstream = upstream_answering(2).await;
    let config = Config {
        rate_limit_per_minute: 1,
        rate_limit_burst: 2,
        ..config_with_upstream(&upstream)
    };
    let app = TestApp::spawn_with(config).await;
    let (key, _) = key_with(Limits::default()).await;

    assert_eq!(chat(&app, &key).await.status(), StatusCode::OK);
    assert_eq!(chat(&app, &key).await.status(), StatusCode::OK);
    assert_eq!(
        chat(&app, &key).await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn a_bucket_expires_when_it_is_full_again() {
    let upstream = upstream_answering(3).await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    // 6 a minute: one interval is 10 s.
    let (key, key_id) = key_with(Limits {
        per_minute: Some(6),
        burst: Some(3),
    })
    .await;
    let config = Config::default();
    let client = redis::Client::open(config.redis_url.expose_secret()).expect("a valid Redis URL");
    let mut redis = client
        .get_multiplexed_async_connection()
        .await
        .unwrap_or_else(|err| panic!("connect to Redis: {err}. {START_THE_STACK}"));
    let bucket = format!("{}ratelimit:{key_id}", config.redis_prefix);

    // One request leaves the bucket one interval short of full: an expiry
    // any later would keep a bucket that means nothing.
    assert_eq!(chat(&app, &key).await.status(), StatusCode::OK);
    let pttl = expiry_ms(&mut redis, &bucket).await;
    assert!(
        (1..=10_000).contains(&pttl),
        "after one request the bucket expires in {pttl} ms"
    );

    // Two more empty it, and it is full again three intervals after the
    // first: never sooner than two intervals from now. An expiry any sooner
    // would hand the key a fresh burst before its time.
    for _ in 0..2 {
        assert_eq!(chat(&app, &key).await.status(), StatusCode::OK);
    }
    let pttl = expiry_ms(&mut redis, &bucket).await;
    assert!(
        (20_000..=30_000).contains(&pttl),
        "after three requests the bucket expires in {pttl} ms"
    );
}

/// How long Redis keeps `bucket`, in milliseconds.
async fn expiry_ms(redis: &mut MultiplexedConnection, bucket: &str) -> i64 {
    redis::cmd("PTTL")
        .arg(bucket)
        .query_async(redis)
        .await
        .expect("read the bucket's expiry")
}

#[tokio::test]
async fn redis_down_returns_503_without_calling_upstream() {
    let upstream = upstream_never_called().await;
    let mut config = config_with_upstream(&upstream);
    config.redis_url = format!("redis://127.0.0.1:{}", closed_port().await).into();
    let app = TestApp::spawn_with(config).await;

    let response = chat_within_3s(&app).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "rate_limit_unavailable"
    );
}

#[tokio::test]
async fn a_redis_that_never_answers_gives_503_within_the_bound() {
    // Takes connections and never says a word, where Redis should be.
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
    config.redis_url = format!("redis://127.0.0.1:{port}").into();
    let app = TestApp::spawn_with(config).await;

    let response = chat_within_3s(&app).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "rate_limit_unavailable"
    );
}

#[tokio::test]
async fn the_limit_is_decided_before_the_body_is_read() {
    let upstream = upstream_answering(1).await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    // One request empties a bucket of 1 that refills once a minute.
    let (key, _) = key_with(Limits {
        per_minute: Some(1),
        burst: Some(1),
    })
    .await;
    assert_eq!(chat(&app, &key).await.status(), StatusCode::OK);
    let port = app.addr.port();

    for route in [CHAT, MESSAGES] {
        // A body announced and never sent: a gateway that read the body
        // first would wait for it, and raw_status's 3 s limit fails.
        let head = format!(
            "POST {route} HTTP/1.1\r\nhost: localhost:{port}\r\ncontent-type: application/json\r\nauthorization: Bearer {}\r\ncontent-length: 1000000\r\nconnection: close\r\n\r\n",
            key.expose_secret()
        );

        assert_eq!(raw_status(&app, &head).await, 429, "{route}");
    }
}
