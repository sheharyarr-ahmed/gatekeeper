//! The Anthropic passthrough, against a wiremock or scripted upstream. No
//! test calls a real provider (Rule 6).

use std::{collections::BTreeSet, sync::mpsc, time::Duration};

use gatekeeper::config::Config;
use reqwest::StatusCode;
use secrecy::ExposeSecret;
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    http::HeaderMap,
    matchers::{any, body_bytes, header, method, path},
};

use crate::helpers::{
    BROKEN_CHUNK, LAST_CHUNK, SSE_HEAD, STOPPED, Step, TEST_PROVIDER_KEY, TestApp,
    assert_next_bytes, body_within_3s, chunk, config_with_anthropic_upstream, json_body,
    next_chunk, scripted_upstream, test_config, upstream_never_called,
};

const MESSAGES: &str = "/anthropic/v1/messages";
const VERSION: &str = "2026-10-21";
const REQUEST: &str = r#"{"model":"claude-haiku-5-5","max_tokens":32,"messages":[{"role":"user","content":"Say hi"}]}"#;
const STREAM_REQUEST: &str = r#"{"model":"claude-haiku-5-5","max_tokens":32,"stream":true,"messages":[{"role":"user","content":"Say hi"}]}"#;

const MESSAGE_START: &str = concat!(
    "event: message_start\n",
    r#"data: {"type":"message_start","message":{"id":"msg_s1","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":9,"output_tokens":1}}}"#,
    "\n\n"
);
const TEXT_DELTA: &str = concat!(
    "event: content_block_delta\n",
    r#"data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hi"}}"#,
    "\n\n"
);
const MESSAGE_STOP: &str = concat!(
    "event: message_stop\n",
    r#"data: {"type":"message_stop"}"#,
    "\n\n"
);

async fn post_messages(app: &TestApp, body: impl Into<reqwest::Body>) -> reqwest::Response {
    app.client
        .post(app.url(MESSAGES))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .body(body)
        .send()
        .await
        .expect("call messages")
}

/// An upstream that answers every request with an empty JSON object.
async fn upstream_answering(expected_calls: u64) -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
        .expect(expected_calls)
        .mount(&upstream)
        .await;
    upstream
}

/// The headers of each request the upstream received, in order.
async fn received_headers(upstream: &MockServer) -> Vec<HeaderMap> {
    upstream
        .received_requests()
        .await
        .expect("wiremock records requests")
        .into_iter()
        .map(|request| request.headers)
        .collect()
}

/// Every value of `name`, in order.
fn values(headers: &HeaderMap, name: &str) -> Vec<String> {
    headers
        .get_all(name)
        .iter()
        .map(|value| value.to_str().expect("an ASCII header").to_owned())
        .collect()
}

/// Settings whose Anthropic upstream follows `steps`, with the made-up key.
fn scripted_config(steps: Vec<Step>) -> Config {
    let mut config = test_config();
    config.anthropic_base_url = scripted_upstream(steps);
    config.anthropic_api_key = Some(TEST_PROVIDER_KEY.into());
    config
}

/// Asserts that `body` is `forwarded`, unchanged, then one Gatekeeper error
/// event in Anthropic's shape carrying `kind` and `message`, and nothing
/// after it.
fn assert_ends_with_anthropic_error_event(
    body: &[u8],
    forwarded: &[u8],
    kind: &str,
    message: &str,
) {
    let tail = String::from_utf8_lossy(&body[body.len().saturating_sub(400)..]);
    assert!(
        body.starts_with(forwarded),
        "the upstream's bytes come first, unchanged; the body ends with {tail:?}"
    );
    let event = std::str::from_utf8(&body[forwarded.len()..]).expect("the error event is UTF-8");
    let data = event
        .strip_prefix("event: error\ndata: ")
        .and_then(|rest| rest.strip_suffix("\n\n"))
        .filter(|data| !data.contains('\n'))
        .unwrap_or_else(|| panic!("one error event with one data line: {event:?}"));
    let data: serde_json::Value = serde_json::from_str(data).expect("the event's data is JSON");
    assert_eq!(
        data,
        json!({ "type": "error", "error": { "type": kind, "message": message } })
    );
}

#[tokio::test]
async fn messages_return_the_upstream_json_unchanged() {
    let upstream = MockServer::start().await;
    let reply = r#"{"id":"msg_s1","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[{"type":"text","text":"Hi!"}],"stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":9,"output_tokens":2}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("content-type", "application/json"))
        .and(body_bytes(REQUEST))
        .respond_with(ResponseTemplate::new(200).set_body_raw(reply, "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    let response = post_messages(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(body_within_3s(response).await, reply.as_bytes());
}

#[tokio::test]
async fn server_key_goes_as_bearer_and_client_credentials_never_travel() {
    let upstream = upstream_answering(2).await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    // The client's Gatekeeper key in `Authorization`, as the client sends
    // it, then in `x-api-key`. Sending it in both at once would get 401.
    app.client
        .post(app.url(MESSAGES))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .body(REQUEST)
        .send()
        .await
        .expect("call messages");
    app.keyless
        .post(app.url(MESSAGES))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .header("x-api-key", app.key().value.expose_secret())
        .body(REQUEST)
        .send()
        .await
        .expect("call messages");

    let received = received_headers(&upstream).await;
    assert_eq!(received.len(), 2);
    for headers in &received {
        // `assert!`, not `assert_eq!`: a failure must not print the values,
        // which could hold the Gatekeeper key.
        assert!(
            values(headers, "authorization") == [format!("Bearer {TEST_PROVIDER_KEY}")],
            "the upstream gets the server's key, and only it"
        );
        assert!(
            headers.get("x-api-key").is_none(),
            "the client's x-api-key never travels"
        );
    }
}

#[tokio::test]
async fn anthropic_version_and_every_beta_header_cross_as_sent() {
    let upstream = upstream_answering(2).await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    app.client
        .post(app.url(MESSAGES))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .header("anthropic-beta", "beta-one-2026-01-01,beta-two-2026-02-02")
        .header("anthropic-beta", "beta-three-2026-03-03")
        .body(REQUEST)
        .send()
        .await
        .expect("call messages");
    // No version at all: Gatekeeper adds none, and Anthropic answers 400.
    app.client
        .post(app.url(MESSAGES))
        .header("content-type", "application/json")
        .body(REQUEST)
        .send()
        .await
        .expect("call messages without a version");

    let received = received_headers(&upstream).await;
    assert_eq!(values(&received[0], "anthropic-version"), [VERSION]);
    assert_eq!(
        values(&received[0], "anthropic-beta"),
        [
            "beta-one-2026-01-01,beta-two-2026-02-02",
            "beta-three-2026-03-03"
        ]
    );
    assert!(
        received[1].get("anthropic-version").is_none(),
        "no default version"
    );
}

#[tokio::test]
async fn other_client_headers_never_travel() {
    let upstream = upstream_answering(1).await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    app.client
        .post(app.url(MESSAGES))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .header("anthropic-dangerous-direct-browser-access", "true")
        .header("origin", "https://evil.example")
        .header("cookie", "session=must-not-travel")
        .header("user-agent", "client/1.0")
        .header("x-client-header", "must-not-travel")
        .body(REQUEST)
        .send()
        .await
        .expect("call messages");

    let headers = &received_headers(&upstream).await[0];
    let sent: BTreeSet<&str> = headers.keys().map(|name| name.as_str()).collect();
    // What the gateway's HTTP client adds itself (host, length, accept),
    // plus the headers the contract lets through.
    let allowed = BTreeSet::from([
        "accept",
        "anthropic-version",
        "authorization",
        "content-length",
        "content-type",
        "host",
    ]);
    assert!(sent.is_subset(&allowed), "unexpected headers: {sent:?}");
}

#[tokio::test]
async fn workspace_id_setting_is_sent_only_when_set() {
    for (setting, expected) in [
        (Some("wrkspc_server"), vec!["wrkspc_server"]),
        (None, vec![]),
    ] {
        let upstream = upstream_answering(1).await;
        let mut config = config_with_anthropic_upstream(&upstream);
        config.anthropic_workspace_id = setting.map(Into::into);
        let app = TestApp::spawn_with(config).await;

        // The client's own workspace header never travels: the server's
        // key decides the workspace.
        app.client
            .post(app.url(MESSAGES))
            .header("content-type", "application/json")
            .header("anthropic-version", VERSION)
            .header("anthropic-workspace-id", "wrkspc_client")
            .body(REQUEST)
            .send()
            .await
            .expect("call messages");

        let headers = &received_headers(&upstream).await[0];
        assert_eq!(
            values(headers, "anthropic-workspace-id"),
            expected,
            "{setting:?}"
        );
    }
}

#[tokio::test]
async fn rejected_server_key_returns_502_without_the_provider_body() {
    let upstream = MockServer::start().await;
    let rejection = r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"},"request_id":"req_s1"}"#;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(401).set_body_raw(rejection, "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    let response = post_messages(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = response.text().await.expect("read the body");
    assert!(
        !body.contains("authentication_error") && !body.contains("req_s1"),
        "the provider's body stays out: {body}"
    );
    let body: serde_json::Value = serde_json::from_str(&body).expect("the body is JSON");
    assert_eq!(body["error"]["type"], "upstream_auth_failed");
}

#[tokio::test]
async fn missing_anthropic_key_returns_503_without_calling_upstream() {
    let upstream = upstream_never_called().await;
    let mut config = config_with_anthropic_upstream(&upstream);
    config.anthropic_api_key = None;
    let app = TestApp::spawn_with(config).await;

    let response = post_messages(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "provider_not_configured"
    );
}

#[tokio::test]
async fn foreign_host_returns_403_without_calling_upstream() {
    let upstream = upstream_never_called().await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    let response = app
        .client
        .post(app.url(MESSAGES))
        .header("host", format!("evil.example:{}", app.addr.port()))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .body(REQUEST)
        .send()
        .await
        .expect("call messages");

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "host_not_allowed"
    );
}

#[tokio::test]
async fn text_plain_post_returns_415_without_calling_upstream() {
    let upstream = upstream_never_called().await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    let response = app
        .client
        .post(app.url(MESSAGES))
        .header("content-type", "text/plain")
        .header("anthropic-version", VERSION)
        .body(REQUEST)
        .send()
        .await
        .expect("call messages");

    assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "unsupported_media_type"
    );
}

#[tokio::test]
async fn oversized_body_returns_413_naming_the_anthropic_limit() {
    let upstream = upstream_never_called().await;
    let mut config = config_with_anthropic_upstream(&upstream);
    // The OpenAI limit stays at its 512 MiB default: only the Anthropic
    // route's own limit can refuse this body.
    config.anthropic_max_body_mib = 1;
    let app = TestApp::spawn_with(config).await;

    let response = post_messages(&app, vec![b' '; 1024 * 1024 + 1]).await;

    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = json_body(response).await;
    assert_eq!(body["error"]["type"], "request_too_large");
    assert_eq!(
        body["error"]["message"],
        "the request body is larger than 1 MiB"
    );
}

#[tokio::test]
async fn anthropic_first_chunk_reaches_the_client_before_the_upstream_finishes() {
    let (open_gate, gate) = mpsc::channel();
    let app = TestApp::spawn_with(scripted_config(vec![
        Step::Send([SSE_HEAD, &chunk(MESSAGE_START)].concat()),
        Step::Gate(gate),
        Step::Send([chunk(TEXT_DELTA), chunk(MESSAGE_STOP), LAST_CHUNK.to_vec()].concat()),
    ]))
    .await;

    // The upstream waits at its gate after its first event, and the gate
    // opens only once the client has that event.
    let mut response =
        tokio::time::timeout(Duration::from_secs(3), post_messages(&app, STREAM_REQUEST))
            .await
            .expect("the status within 3 s, while the upstream waits at its gate");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/event-stream; charset=utf-8"
    );
    assert_next_bytes(&mut response, MESSAGE_START).await;

    open_gate.send(()).expect("the upstream waits at its gate");
    assert_next_bytes(&mut response, &[TEXT_DELTA, MESSAGE_STOP].concat()).await;
    assert!(
        next_chunk(&mut response).await.is_none(),
        "nothing after message_stop"
    );
}

#[tokio::test]
async fn anthropic_break_mid_stream_ends_with_an_anthropic_error_event() {
    // The connection closes halfway through a chunk.
    let app = TestApp::spawn_with(scripted_config(vec![Step::Send(
        [
            SSE_HEAD,
            &chunk(MESSAGE_START),
            &chunk(TEXT_DELTA),
            BROKEN_CHUNK,
        ]
        .concat(),
    )]))
    .await;

    let response = post_messages(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = body_within_3s(response).await;
    assert_ends_with_anthropic_error_event(
        &body,
        [MESSAGE_START, TEXT_DELTA].concat().as_bytes(),
        "upstream_unavailable",
        STOPPED,
    );
}

#[tokio::test]
async fn upstream_error_event_passes_through_untouched() {
    // Anthropic can fail after its 200: it sends an error event and stops.
    let error = concat!(
        "event: error\n",
        r#"data: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
        "\n\n"
    );
    let app = TestApp::spawn_with(scripted_config(vec![Step::Send(
        [SSE_HEAD, &chunk(MESSAGE_START), &chunk(error), LAST_CHUNK].concat(),
    )]))
    .await;

    let response = post_messages(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_within_3s(response).await,
        [MESSAGE_START, error].concat().as_bytes()
    );
}
