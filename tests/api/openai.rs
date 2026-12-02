//! The OpenAI passthrough, against a wiremock upstream. No test calls a real
//! provider (Rule 6).

use std::{
    io::{Read, Write},
    net::TcpListener,
    thread,
    time::Duration,
};

use reqwest::StatusCode;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_bytes, header, method, path},
};

use crate::helpers::{
    Step, TEST_PROVIDER_KEY, TestApp, closed_port, config_with_upstream, json_body,
    scripted_upstream, test_config, upstream_never_called,
};

const CHAT: &str = "/openai/v1/chat/completions";
const REQUEST: &str = r#"{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Say hi"}]}"#;

/// A provider that sends stream headers at once, then holds the body for ten
/// seconds: a gateway that reads the reply would wait that long. wiremock
/// cannot do this, as it sends each reply whole.
fn slow_streaming_upstream() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a free local port");
    let addr = listener.local_addr().expect("read the bound address");
    thread::spawn(move || {
        let Ok((mut socket, _)) = listener.accept() else {
            return;
        };
        let mut request = [0; 64 * 1024];
        let _ = socket.read(&mut request);
        let _ = socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n");
        thread::sleep(Duration::from_secs(10));
        let _ = socket.write_all(b"data: [DONE]\n\n");
    });
    format!("http://{addr}")
}

async fn post_chat(app: &TestApp, body: impl Into<reqwest::Body>) -> reqwest::Response {
    app.client
        .post(app.url(CHAT))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .expect("call chat completions")
}

#[tokio::test]
async fn chat_completion_returns_the_upstream_json_unchanged() {
    let upstream = MockServer::start().await;
    let reply = r#"{"id":"chatcmpl-s0","object":"chat.completion","model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"Hi!"},"finish_reason":"stop"}],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(header("content-type", "application/json"))
        .and(header(
            "authorization",
            format!("Bearer {TEST_PROVIDER_KEY}").as_str(),
        ))
        .and(body_bytes(REQUEST))
        .respond_with(ResponseTemplate::new(200).set_body_raw(reply, "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(
        response.bytes().await.expect("read the body"),
        reply.as_bytes()
    );
}

#[tokio::test]
async fn client_authorization_is_never_forwarded() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    app.client
        .post(app.url(CHAT))
        .header("content-type", "application/json")
        .header("authorization", "Bearer sk-client-key-must-not-travel")
        .header("x-client-header", "must-not-travel")
        .body(REQUEST)
        .send()
        .await
        .expect("call chat completions");

    let received = upstream
        .received_requests()
        .await
        .expect("wiremock records requests");
    assert_eq!(received.len(), 1);
    let headers = &received[0].headers;
    let authorizations: Vec<&str> = headers
        .get_all("authorization")
        .iter()
        .map(|value| value.to_str().expect("an ASCII header"))
        .collect();
    assert_eq!(authorizations, [format!("Bearer {TEST_PROVIDER_KEY}")]);
    assert!(
        headers.get("x-client-header").is_none(),
        "only content-type crosses from the client"
    );
}

#[tokio::test]
async fn upstream_error_status_and_body_pass_through() {
    let upstream = MockServer::start().await;
    let error = r#"{"error":{"message":"Rate limit reached for gpt-4o-mini","type":"requests","param":null,"code":"rate_limit_exceeded"}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(429).set_body_raw(error, "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(
        response.bytes().await.expect("read the body"),
        error.as_bytes()
    );
}

#[tokio::test]
async fn unreachable_upstream_returns_502_without_leaking_the_key() {
    let port = closed_port().await;
    let mut config = test_config();
    config.openai_base_url = format!("http://127.0.0.1:{port}");
    config.openai_api_key = Some(TEST_PROVIDER_KEY.into());
    let app = TestApp::spawn_with(config).await;

    let response = post_chat(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = response.text().await.expect("read the body");
    assert!(!body.contains(TEST_PROVIDER_KEY), "{body}");
    assert!(
        !body.contains(&port.to_string()),
        "the upstream address must not reach the client: {body}"
    );
    let body: serde_json::Value = serde_json::from_str(&body).expect("the body is JSON");
    assert_eq!(body["error"]["type"], "upstream_unavailable");
}

#[tokio::test]
async fn slow_upstream_returns_504() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("{}", "application/json")
                .set_delay(Duration::from_secs(2)),
        )
        .mount(&upstream)
        .await;
    let mut config = config_with_upstream(&upstream);
    config.upstream_first_byte_timeout = Duration::from_millis(200);
    let app = TestApp::spawn_with(config).await;

    let response = post_chat(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "upstream_timeout"
    );
}

#[tokio::test]
async fn stream_true_returns_400_without_calling_upstream() {
    let upstream = upstream_never_called().await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(
        &app,
        r#"{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"Say hi"}]}"#,
    )
    .await;

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "streaming_not_supported"
    );
}

#[tokio::test]
async fn missing_provider_key_returns_503_without_calling_upstream() {
    let upstream = upstream_never_called().await;
    let mut config = config_with_upstream(&upstream);
    config.openai_api_key = None;
    let app = TestApp::spawn_with(config).await;

    let response = post_chat(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "provider_not_configured"
    );
}

#[tokio::test]
async fn oversized_body_returns_413_envelope() {
    let upstream = upstream_never_called().await;
    let mut config = config_with_upstream(&upstream);
    config.openai_max_body_mib = 1;
    let app = TestApp::spawn_with(config).await;

    let response = post_chat(&app, vec![b' '; 1024 * 1024 + 1]).await;

    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = json_body(response).await;
    assert_eq!(body["error"]["type"], "request_too_large");
    assert_eq!(
        body["error"]["message"],
        "the request body is larger than 1 MiB"
    );
}

#[tokio::test]
async fn bodies_past_s0s_2_mib_limit_reach_the_upstream() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    // The default limit: 512 MiB.
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    let size = 3 * 1024 * 1024;

    let response = post_chat(&app, vec![b' '; size]).await;

    assert_eq!(response.status(), StatusCode::OK);
    let received = upstream
        .received_requests()
        .await
        .expect("wiremock records requests");
    assert_eq!(received[0].body.len(), size);
}

#[tokio::test]
async fn idle_whole_reply_returns_504() {
    let upstream = scripted_upstream(vec![
        Step::Send(
            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 64\r\n\r\n{\"id\":"
                .to_vec(),
        ),
        Step::Wait(Duration::from_secs(10)),
    ]);
    let mut config = test_config();
    config.openai_base_url = upstream;
    config.openai_api_key = Some(TEST_PROVIDER_KEY.into());
    config.upstream_idle_timeout = Duration::from_millis(200);
    let app = TestApp::spawn_with(config).await;

    let response = tokio::time::timeout(Duration::from_secs(3), post_chat(&app, REQUEST))
        .await
        .expect("an answer within 3 s, while the upstream stays quiet for 10 s");

    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "upstream_timeout"
    );
}

#[tokio::test]
async fn steady_slow_reply_is_not_cut() {
    let reply = br#"{"id":"chatcmpl-steady","object":"chat.completion","choices":[]}"#;
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
        reply.len()
    );
    // 20 pieces, 75 ms apart: 1.5 s in all, longer than either timeout, with
    // every silence far shorter than the idle timeout.
    let mut steps = vec![Step::Send(head.into_bytes())];
    for piece in reply.chunks(reply.len().div_ceil(20)) {
        steps.push(Step::Wait(Duration::from_millis(75)));
        steps.push(Step::Send(piece.to_vec()));
    }
    let mut config = test_config();
    config.openai_base_url = scripted_upstream(steps);
    config.openai_api_key = Some(TEST_PROVIDER_KEY.into());
    config.upstream_first_byte_timeout = Duration::from_secs(1);
    config.upstream_idle_timeout = Duration::from_secs(1);
    let app = TestApp::spawn_with(config).await;

    let response = post_chat(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.bytes().await.expect("read the body"),
        reply.as_slice()
    );
}

#[tokio::test]
async fn streamed_reply_is_refused_unread() {
    let mut config = test_config();
    config.openai_base_url = slow_streaming_upstream();
    config.openai_api_key = Some(TEST_PROVIDER_KEY.into());
    let app = TestApp::spawn_with(config).await;
    // serde_json refuses the lone surrogate escape, so the request check
    // cannot see "stream": true and the body goes upstream.
    let body = r#"{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"Say hi \ud83d"}]}"#;

    let response = tokio::time::timeout(Duration::from_secs(3), post_chat(&app, body))
        .await
        .expect("an answer within 3 s, while the upstream holds its stream for 10 s");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "streaming_not_supported"
    );
}

#[tokio::test]
async fn rejected_server_key_returns_502_without_the_provider_body() {
    let upstream = MockServer::start().await;
    // OpenAI's 401 quotes the start and the end of the key it rejected.
    let key = TEST_PROVIDER_KEY;
    let (start, end) = (&key[..8], &key[key.len() - 4..]);
    let rejection = format!(
        r#"{{"error":{{"message":"Incorrect API key provided: {start}****{end}.","type":"invalid_request_error","param":null,"code":"invalid_api_key"}}}}"#
    );
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(401).set_body_raw(rejection, "application/json"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(&app, REQUEST).await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = response.text().await.expect("read the body");
    assert!(
        !body.contains(start) && !body.contains(end),
        "no part of the key reaches the client: {body}"
    );
    let body: serde_json::Value = serde_json::from_str(&body).expect("the body is JSON");
    assert_eq!(body["error"]["type"], "upstream_auth_failed");
}
