//! The OpenAI passthrough, against a wiremock upstream. No test calls a real
//! provider (Rule 6).

use std::{sync::mpsc, time::Duration};

use gatekeeper::config::Config;
use reqwest::StatusCode;
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_bytes, body_partial_json, header, method, path},
};

use crate::helpers::{
    BROKEN_CHUNK, LAST_CHUNK, SSE_HEAD, STOPPED, Step, TEST_PROVIDER_KEY, TestApp, WENT_QUIET,
    assert_next_bytes, body_within_3s, chunk, closed_port, config_with_upstream, json_body,
    next_chunk, scripted_upstream, test_config, upstream_never_called,
};

const CHAT: &str = "/openai/v1/chat/completions";
const REQUEST: &str = r#"{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Say hi"}]}"#;
/// A streaming request that already asks for usage, so Gatekeeper forwards it
/// as it is.
const STREAM_REQUEST: &str = r#"{"model":"gpt-4o-mini","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Say hi"}]}"#;

const EVENT_1: &str = concat!(
    r#"data: {"id":"chatcmpl-s1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"role":"assistant","content":"Hi"},"finish_reason":null}]}"#,
    "\n\n"
);
const EVENT_2: &str = concat!(
    r#"data: {"id":"chatcmpl-s1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#,
    "\n\n"
);
const DONE: &str = "data: [DONE]\n\n";
/// The usage chunk O1 describes: `choices` is empty and `usage` an object.
const USAGE_CHUNK: &str = concat!(
    r#"data: {"id":"chatcmpl-s1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11,"prompt_tokens_details":{"cached_tokens":0,"cache_write_tokens":0}}}"#,
    "\n\n"
);

/// Settings whose OpenAI upstream follows `steps`, with the made-up key.
fn scripted_config(steps: Vec<Step>) -> Config {
    let mut config = test_config();
    config.openai_base_url = scripted_upstream(steps);
    config.openai_api_key = Some(TEST_PROVIDER_KEY.into());
    config
}

/// Asserts that `body` is `forwarded`, unchanged, then one Gatekeeper error
/// event carrying `kind` and `message`, and nothing after it.
fn assert_ends_with_error_event(body: &[u8], forwarded: &[u8], kind: &str, message: &str) {
    let tail = String::from_utf8_lossy(&body[body.len().saturating_sub(400)..]);
    assert!(
        body.starts_with(forwarded),
        "the upstream's bytes come first, unchanged; the body ends with {tail:?}"
    );
    let event = std::str::from_utf8(&body[forwarded.len()..]).expect("the error event is UTF-8");
    let data = event
        .strip_prefix("data: ")
        .and_then(|rest| rest.strip_suffix("\n\n"))
        .filter(|data| !data.contains('\n'))
        .unwrap_or_else(|| panic!("one event with one data line: {event:?}"));
    let data: serde_json::Value = serde_json::from_str(data).expect("the event's data is JSON");
    assert_eq!(
        data,
        json!({ "error": { "type": kind, "message": message } })
    );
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

    // The client sends its Gatekeeper key as `Authorization: Bearer`.
    app.client
        .post(app.url(CHAT))
        .header("content-type", "application/json")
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
    // `assert!`, not `assert_eq!`: a failure must not print the values, which
    // could hold the Gatekeeper key.
    assert!(
        authorizations == [format!("Bearer {TEST_PROVIDER_KEY}")],
        "the upstream gets the server's key, and only it"
    );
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
async fn stream_true_is_forwarded_and_streamed() {
    let upstream = MockServer::start().await;
    let stream = [EVENT_1, EVENT_2, DONE].concat();
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_partial_json(json!({ "stream": true })))
        .respond_with(ResponseTemplate::new(200).set_body_raw(stream.clone(), "text/event-stream"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(
        &app,
        r#"{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"Say hi"}]}"#,
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    assert_eq!(body_within_3s(response).await, stream.as_bytes());
}

#[tokio::test]
async fn openai_stream_without_usage_gets_it_added_upstream_and_filtered_for_the_client() {
    let upstream = MockServer::start().await;
    let stream = [EVENT_1, EVENT_2, USAGE_CHUNK, DONE].concat();
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(stream, "text/event-stream"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(
        &app,
        r#"{"model":"gpt-4o-mini", "stream":true,"temperature":1e2,"messages":[{"role":"user","content":"Say hi"}]}"#,
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_within_3s(response).await,
        [EVENT_1, EVENT_2, DONE].concat().as_bytes(),
        "every event but the usage chunk, byte for byte"
    );
    let received = upstream
        .received_requests()
        .await
        .expect("wiremock records requests");
    assert_eq!(
        std::str::from_utf8(&received[0].body).expect("a UTF-8 body"),
        r#"{"model":"gpt-4o-mini","stream":true,"temperature":1e2,"messages":[{"role":"user","content":"Say hi"}],"stream_options":{"include_usage":true}}"#,
        "values as the client wrote them; include_usage added last"
    );
}

#[tokio::test]
async fn openai_stream_that_asks_for_usage_is_forwarded_byte_for_byte() {
    let upstream = MockServer::start().await;
    let stream = [EVENT_1, EVENT_2, USAGE_CHUNK, DONE].concat();
    let request = r#"{ "model": "gpt-4o-mini", "stream": true, "stream_options": {"include_usage": true}, "messages": [{"role": "user", "content": "Say hi"}] }"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_bytes(request))
        .respond_with(ResponseTemplate::new(200).set_body_raw(stream.clone(), "text/event-stream"))
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(&app, request).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_within_3s(response).await,
        stream.as_bytes(),
        "the usage chunk the client asked for reaches it"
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
async fn unreadable_stream_body_still_streams_unbuffered() {
    let app = TestApp::spawn_with(scripted_config(vec![
        Step::Send([SSE_HEAD, &chunk(EVENT_1)].concat()),
        Step::Wait(Duration::from_secs(10)),
        Step::Send([chunk(DONE).as_slice(), LAST_CHUNK].concat()),
    ]))
    .await;
    // serde_json refuses a leading byte order mark, so Gatekeeper cannot see
    // "stream": true in the body, and sends it as it came. The reply's
    // content-type decides. (A lone surrogate escape no longer serves: the
    // usage edit only scans values, and serde_json scanning a string checks
    // just the hex digits of a \u escape.)
    let body = concat!(
        "\u{feff}",
        r#"{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"Say hi"}]}"#
    );

    let mut response = tokio::time::timeout(Duration::from_secs(3), post_chat(&app, body))
        .await
        .expect("an answer within 3 s, while the upstream holds the rest of its stream for 10 s");

    assert_eq!(response.status(), StatusCode::OK);
    assert_next_bytes(&mut response, EVENT_1).await;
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

#[tokio::test]
async fn openai_first_chunk_reaches_the_client_before_the_upstream_finishes() {
    let (open_gate, gate) = mpsc::channel();
    let app = TestApp::spawn_with(scripted_config(vec![
        Step::Send([SSE_HEAD, &chunk(EVENT_1)].concat()),
        Step::Gate(gate),
        Step::Send([chunk(EVENT_2), chunk(DONE), LAST_CHUNK.to_vec()].concat()),
    ]))
    .await;

    // The upstream waits at its gate after event 1, and the gate opens only
    // once the client has event 1. A gateway that held the reply would send
    // nothing, and the 3 s limits fail the test.
    let mut response =
        tokio::time::timeout(Duration::from_secs(3), post_chat(&app, STREAM_REQUEST))
            .await
            .expect("the status within 3 s, while the upstream waits at its gate");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/event-stream; charset=utf-8"
    );
    assert_next_bytes(&mut response, EVENT_1).await;

    open_gate.send(()).expect("the upstream waits at its gate");
    assert_next_bytes(&mut response, &[EVENT_2, DONE].concat()).await;
    assert!(
        next_chunk(&mut response).await.is_none(),
        "nothing after [DONE]"
    );
}

#[tokio::test]
async fn openai_stream_bytes_reach_the_client_unchanged() {
    // A comment, CRLF and LF line ends, a data field over two lines, the
    // usage chunk the client asked for, and the end: all byte for byte.
    let stream = concat!(
        ": keep-alive\n\n",
        r#"data: {"id":"chatcmpl-s1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"Hi"}}]}"#,
        "\r\n\r\n",
        r#"data: {"id":"chatcmpl-s1","object":"chat.completion.chunk","#,
        "\r\n",
        r#"data: "choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#,
        "\n\n",
        r#"data: {"id":"chatcmpl-s1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}"#,
        "\n\n",
        "data: [DONE]\n\n",
    );
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_bytes(STREAM_REQUEST))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(stream, "text/event-stream; charset=utf-8"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post_chat(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/event-stream; charset=utf-8"
    );
    assert_eq!(body_within_3s(response).await, stream.as_bytes());
}

#[tokio::test]
async fn openai_break_mid_stream_ends_with_an_error_event() {
    // The connection closes halfway through a chunk.
    let app = TestApp::spawn_with(scripted_config(vec![Step::Send(
        [SSE_HEAD, &chunk(EVENT_1), BROKEN_CHUNK].concat(),
    )]))
    .await;

    let response = post_chat(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = body_within_3s(response).await;
    // The part of the broken event never reaches the client.
    assert_ends_with_error_event(&body, EVENT_1.as_bytes(), "upstream_unavailable", STOPPED);
}

#[tokio::test]
async fn openai_idle_upstream_mid_stream_ends_with_a_timeout_event() {
    let mut config = scripted_config(vec![
        Step::Send([SSE_HEAD, &chunk(EVENT_1)].concat()),
        Step::Wait(Duration::from_secs(10)),
    ]);
    config.upstream_idle_timeout = Duration::from_millis(200);
    let app = TestApp::spawn_with(config).await;

    let response = post_chat(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = body_within_3s(response).await;
    assert_ends_with_error_event(&body, EVENT_1.as_bytes(), "upstream_timeout", WENT_QUIET);
}

#[tokio::test]
async fn openai_steady_slow_stream_is_not_cut() {
    // 20 events, 75 ms apart: 1.5 s in all, longer than either timeout, with
    // every silence far shorter than the idle timeout.
    let mut steps = vec![Step::Send(SSE_HEAD.to_vec())];
    let mut stream = String::new();
    for n in 0..20 {
        let event = format!("data: {{\"id\":\"chatcmpl-steady\",\"n\":{n}}}\n\n");
        steps.push(Step::Wait(Duration::from_millis(75)));
        steps.push(Step::Send(chunk(&event)));
        stream.push_str(&event);
    }
    steps.push(Step::Send([chunk(DONE).as_slice(), LAST_CHUNK].concat()));
    stream.push_str(DONE);
    let mut config = scripted_config(steps);
    config.upstream_first_byte_timeout = Duration::from_secs(1);
    config.upstream_idle_timeout = Duration::from_secs(1);
    let app = TestApp::spawn_with(config).await;

    let response = post_chat(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body_within_3s(response).await, stream.as_bytes());
}

#[tokio::test]
async fn openai_stream_without_done_ends_with_an_error_event() {
    // A clean end of the body, but no `data: [DONE]` before it.
    let app = TestApp::spawn_with(scripted_config(vec![Step::Send(
        [SSE_HEAD, &chunk(EVENT_1), &chunk(EVENT_2), LAST_CHUNK].concat(),
    )]))
    .await;

    let response = post_chat(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = body_within_3s(response).await;
    assert_ends_with_error_event(
        &body,
        [EVENT_1, EVENT_2].concat().as_bytes(),
        "upstream_unavailable",
        STOPPED,
    );
}

#[tokio::test]
async fn openai_error_event_from_the_provider_passes_through_alone() {
    // OpenAI reports a failure mid-stream with an error event and ends the
    // stream there. The SDK raises it; a second error event from Gatekeeper
    // would only bury it.
    let error = concat!(
        r#"data: {"error":{"message":"The server had an error while processing your request.","type":"server_error","param":null,"code":null}}"#,
        "\n\n"
    );
    let app = TestApp::spawn_with(scripted_config(vec![Step::Send(
        [SSE_HEAD, &chunk(EVENT_1), &chunk(error), LAST_CHUNK].concat(),
    )]))
    .await;

    let response = post_chat(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_within_3s(response).await,
        [EVENT_1, error].concat().as_bytes()
    );
}

#[tokio::test]
async fn upstream_failing_before_its_first_event_returns_502() {
    for (case, reply) in [
        ("broken inside event 1", [SSE_HEAD, BROKEN_CHUNK].concat()),
        ("ended with no event", [SSE_HEAD, LAST_CHUNK].concat()),
    ] {
        let app = TestApp::spawn_with(scripted_config(vec![Step::Send(reply)])).await;

        let response = post_chat(&app, STREAM_REQUEST).await;

        assert_eq!(response.status(), StatusCode::BAD_GATEWAY, "{case}");
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(
            json_body(response).await["error"]["type"],
            "upstream_unavailable",
            "{case}"
        );
    }
}

#[tokio::test]
async fn upstream_silent_before_its_first_event_returns_504() {
    // Part of event 1 arrives, then nothing. The idle timeout stays at its
    // default, so only the first-event deadline can answer in time.
    let mut config = scripted_config(vec![
        Step::Send([SSE_HEAD, &chunk(&EVENT_1.as_bytes()[..20])].concat()),
        Step::Wait(Duration::from_secs(10)),
    ]);
    config.upstream_first_byte_timeout = Duration::from_millis(200);
    let app = TestApp::spawn_with(config).await;

    let response = tokio::time::timeout(Duration::from_secs(3), post_chat(&app, STREAM_REQUEST))
        .await
        .expect("an answer within 3 s, while the upstream stays quiet for 10 s");

    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "upstream_timeout"
    );
}

#[tokio::test]
async fn client_disconnect_closes_the_upstream_connection() {
    let (report, closed) = mpsc::channel();
    let app = TestApp::spawn_with(scripted_config(vec![
        Step::Send([SSE_HEAD, &chunk(EVENT_1)].concat()),
        Step::AwaitClose(report),
    ]))
    .await;
    let mut response =
        tokio::time::timeout(Duration::from_secs(3), post_chat(&app, STREAM_REQUEST))
            .await
            .expect("the status within 3 s");
    assert_next_bytes(&mut response, EVENT_1).await;

    // The upstream sends nothing more, so only the client leaving can make
    // the gateway close the upstream.
    drop(response);

    let closed = tokio::task::spawn_blocking(move || closed.recv_timeout(Duration::from_secs(5)))
        .await
        .expect("join the waiting task")
        .expect("the upstream reports within 5 s");
    assert!(
        closed,
        "the gateway kept the upstream connection open after the client left"
    );
}

#[tokio::test]
async fn stream_cut_inside_an_oversized_event_ends_it_before_the_error_event() {
    // Past the splitter's 1 MiB limit an event is passed on as it comes, so
    // the client already has part of it when the upstream stops. The cut
    // event is a comment: without the blank line that ends it, the error
    // event would be read as more of the comment and never seen.
    let oversized = [b": ".as_slice(), &vec![b'x'; 1024 * 1024 + 1]].concat();
    let app = TestApp::spawn_with(scripted_config(vec![Step::Send(
        [SSE_HEAD, &chunk(EVENT_1), &chunk(&oversized), LAST_CHUNK].concat(),
    )]))
    .await;

    let response = post_chat(&app, STREAM_REQUEST).await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = body_within_3s(response).await;
    let forwarded = [EVENT_1.as_bytes(), &oversized, b"\n\n"].concat();
    assert_ends_with_error_event(&body, &forwarded, "upstream_unavailable", STOPPED);
}
