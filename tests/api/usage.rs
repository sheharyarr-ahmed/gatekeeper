//! Usage rows: one per request Gatekeeper sends upstream, read back from the
//! compose Postgres. Each test tags its reply's id or its request's model
//! with a value no other test uses, and finds its row by it.

use std::{sync::mpsc, time::Duration};

use gatekeeper::{
    config::Config,
    keys::{self, Limits},
};
use reqwest::StatusCode;
use secrecy::ExposeSecret;
use sqlx::AssertSqlSafe;
use tokio::sync::oneshot;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

use crate::helpers::{
    By, SSE_HEAD, Step, TEST_PROVIDER_KEY, TestApp, body_within_3s, chunk, closed_port,
    config_with_anthropic_upstream, config_with_upstream, fresh_db, json_body, next_chunk,
    pool_for, raw_post, raw_status, scripted_upstream, send_and_leave, test_config, test_db,
    the_usage_row, unique, upstream_never_called,
};

const CHAT: &str = "/openai/v1/chat/completions";
const MESSAGES: &str = "/anthropic/v1/messages";
const VERSION: &str = "2026-10-21";

/// Usage as OpenAI reports it: 1,000 prompt tokens, 200 of them cached and
/// 100 written to the cache, and 50 completion tokens.
const OPENAI_USAGE: &str = r#"{"prompt_tokens":1000,"completion_tokens":50,"total_tokens":1050,"prompt_tokens_details":{"cached_tokens":200,"cache_write_tokens":100}}"#;

/// One chunk of an OpenAI stream on the standard tier, as an event.
fn openai_chunk(id: &str, model: &str, choices: &str, usage: &str) -> String {
    format!(
        r#"data: {{"id":"{id}","object":"chat.completion.chunk","created":1,"model":"{model}","service_tier":"default","choices":{choices},"usage":{usage}}}"#
    ) + "\n\n"
}

/// An OpenAI stream as the provider sends it when asked for usage: three
/// chunks, the usage chunk, then `[DONE]`.
fn openai_events(id: &str, model: &str) -> [String; 5] {
    [
        openai_chunk(
            id,
            model,
            r#"[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]"#,
            "null",
        ),
        openai_chunk(
            id,
            model,
            r#"[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]"#,
            "null",
        ),
        openai_chunk(
            id,
            model,
            r#"[{"index":0,"delta":{},"finish_reason":"stop"}]"#,
            "null",
        ),
        openai_chunk(id, model, "[]", OPENAI_USAGE),
        "data: [DONE]\n\n".to_owned(),
    ]
}

/// A whole OpenAI chat completion on the standard tier, with
/// [`OPENAI_USAGE`].
fn openai_reply(id: &str, model: &str) -> String {
    format!(
        r#"{{"id":"{id}","object":"chat.completion","created":1,"model":"{model}","service_tier":"default","choices":[{{"index":0,"message":{{"role":"assistant","content":"Hi"}},"finish_reason":"stop"}}],"usage":{OPENAI_USAGE}}}"#
    )
}

/// Anthropic's counts at `message_start`: 100 input tokens, 1,000 read from
/// the cache, 200 written to it (150 for 5 minutes, 50 for an hour), and the
/// first output token.
const ANTHROPIC_START_USAGE: &str = r#"{"input_tokens":100,"cache_creation_input_tokens":200,"cache_read_input_tokens":1000,"cache_creation":{"ephemeral_5m_input_tokens":150,"ephemeral_1h_input_tokens":50},"output_tokens":1,"service_tier":"standard"}"#;

fn anthropic_event(name: &str, data: &str) -> String {
    format!("event: {name}\ndata: {data}\n\n")
}

fn anthropic_start(id: &str) -> String {
    anthropic_event(
        "message_start",
        &format!(
            r#"{{"type":"message_start","message":{{"id":"{id}","type":"message","role":"assistant","content":[],"model":"test-claude","stop_reason":null,"stop_sequence":null,"usage":{ANTHROPIC_START_USAGE}}}}}"#
        ),
    )
}

fn anthropic_delta() -> String {
    anthropic_event(
        "content_block_delta",
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hi"}}"#,
    )
}

/// An Anthropic stream whose `message_delta` brings the output count to 40.
fn anthropic_stream(id: &str) -> String {
    [
        anthropic_start(id),
        anthropic_event(
            "content_block_start",
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
        ),
        anthropic_delta(),
        anthropic_event(
            "content_block_stop",
            r#"{"type":"content_block_stop","index":0}"#,
        ),
        anthropic_event(
            "message_delta",
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":40}}"#,
        ),
        anthropic_event("message_stop", r#"{"type":"message_stop"}"#),
    ]
    .concat()
}

/// A whole Anthropic message with the stream's final counts.
fn anthropic_reply(id: &str) -> String {
    format!(
        r#"{{"id":"{id}","type":"message","role":"assistant","model":"test-claude","content":[{{"type":"text","text":"Hi"}}],"stop_reason":"end_turn","stop_sequence":null,"usage":{{"input_tokens":100,"cache_creation_input_tokens":200,"cache_read_input_tokens":1000,"cache_creation":{{"ephemeral_5m_input_tokens":150,"ephemeral_1h_input_tokens":50}},"output_tokens":40,"service_tier":"standard"}}}}"#
    )
}

async fn openai_upstream(status: u16, body: String, content_type: &str) -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(status).set_body_raw(body, content_type))
        .expect(1)
        .mount(&upstream)
        .await;
    upstream
}

async fn anthropic_upstream(body: String, content_type: &str) -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, content_type))
        .expect(1)
        .mount(&upstream)
        .await;
    upstream
}

async fn post(app: &TestApp, route: &str, body: String) -> reqwest::Response {
    app.client
        .post(app.url(route))
        .header("content-type", "application/json")
        .header("anthropic-version", VERSION)
        .body(body)
        .send()
        .await
        .expect("send the request")
}

fn chat_request(model: &str, stream: bool) -> String {
    format!(
        r#"{{"model":"{model}","stream":{stream},"messages":[{{"role":"user","content":"Say hi"}}]}}"#
    )
}

fn messages_request(stream: bool) -> String {
    format!(
        r#"{{"model":"test-claude","max_tokens":32,"stream":{stream},"messages":[{{"role":"user","content":"Say hi"}}]}}"#
    )
}

fn tokens(row: &crate::helpers::UsageRow) -> [Option<i64>; 4] {
    [
        row.input_tokens,
        row.output_tokens,
        row.cache_read_input_tokens,
        row.cache_write_input_tokens,
    ]
}

#[tokio::test]
async fn openai_stream_writes_one_row_with_the_providers_usage_and_cost() {
    let id = unique("chatcmpl");
    let upstream = openai_upstream(
        200,
        openai_events(&id, "test-gpt").concat(),
        "text/event-stream",
    )
    .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post(&app, CHAT, chat_request("test-gpt", true)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;

    let row = the_usage_row(&test_db(), By::ResponseId, &id).await;
    assert_eq!(row.provider, "openai");
    assert_eq!(row.model.as_deref(), Some("test-gpt"));
    assert!(row.streamed);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.outcome, "completed");
    // The usage chunk's own fields: prompt, completion, cached, written.
    assert_eq!(tokens(&row), [Some(1_000), Some(50), Some(200), Some(100)]);
    // test-gpt in the fixture table (as of 2026-01-01): input 2.00, cached
    // 0.50, cache write 2.50, output 8.00 USD per MTok. 700 uncached x 2.00
    // + 200 x 0.50 + 100 x 2.50 + 50 x 8.00 = 2,150 micro-dollars.
    assert_eq!(row.cost_micro_usd, Some(2_150));
    assert_eq!(row.price_date.as_deref(), Some("2026-01-01"));
    assert!(
        row.ttft_ms.is_some_and(|ttft| ttft <= row.latency_ms),
        "{row:?}"
    );
}

#[tokio::test]
async fn openai_whole_reply_writes_one_row() {
    let id = unique("chatcmpl");
    // The reply names a dated id; the table lists it beside the alias.
    let upstream = openai_upstream(
        200,
        openai_reply(&id, "test-gpt-2026-01-01"),
        "application/json",
    )
    .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post(&app, CHAT, chat_request("test-gpt", false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;

    let row = the_usage_row(&test_db(), By::ResponseId, &id).await;
    assert_eq!(row.model.as_deref(), Some("test-gpt-2026-01-01"));
    assert!(!row.streamed);
    assert_eq!((row.status, row.outcome.as_str()), (Some(200), "completed"));
    assert_eq!(tokens(&row), [Some(1_000), Some(50), Some(200), Some(100)]);
    assert_eq!(row.cost_micro_usd, Some(2_150));
    assert_eq!(row.price_date.as_deref(), Some("2026-01-01"));
    assert_eq!(row.ttft_ms, None);
}

#[tokio::test]
async fn anthropic_stream_writes_one_row_with_the_providers_usage_and_cost() {
    let id = unique("msg");
    let upstream = anthropic_upstream(anthropic_stream(&id), "text/event-stream").await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    let response = post(&app, MESSAGES, messages_request(true)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;

    let row = the_usage_row(&test_db(), By::ResponseId, &id).await;
    assert_eq!(row.provider, "anthropic");
    assert_eq!(row.model.as_deref(), Some("test-claude"));
    assert!(row.streamed);
    assert_eq!((row.status, row.outcome.as_str()), (Some(200), "completed"));
    // Input, output (message_delta's cumulative 40), cache reads, cache
    // writes: Anthropic's own fields.
    assert_eq!(tokens(&row), [Some(100), Some(40), Some(1_000), Some(200)]);
    // test-claude in the fixture table (as of 2026-01-02): input 3, 5-minute
    // write 3.75, 1-hour write 6, cache read 0.30, output 15 USD per MTok.
    // 100 x 3 + 150 x 3.75 + 50 x 6 + 1,000 x 0.30 + 40 x 15 = 2,062.5,
    // rounded half up to 2,063 micro-dollars.
    assert_eq!(row.cost_micro_usd, Some(2_063));
    assert_eq!(row.price_date.as_deref(), Some("2026-01-02"));
    assert!(
        row.ttft_ms.is_some_and(|ttft| ttft <= row.latency_ms),
        "{row:?}"
    );
}

#[tokio::test]
async fn anthropic_whole_reply_writes_one_row() {
    let id = unique("msg");
    let upstream = anthropic_upstream(anthropic_reply(&id), "application/json").await;
    let app = TestApp::spawn_with(config_with_anthropic_upstream(&upstream)).await;

    let response = post(&app, MESSAGES, messages_request(false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;

    let row = the_usage_row(&test_db(), By::ResponseId, &id).await;
    assert_eq!(row.provider, "anthropic");
    assert!(!row.streamed);
    assert_eq!((row.status, row.outcome.as_str()), (Some(200), "completed"));
    assert_eq!(tokens(&row), [Some(100), Some(40), Some(1_000), Some(200)]);
    assert_eq!(row.cost_micro_usd, Some(2_063));
    assert_eq!(row.price_date.as_deref(), Some("2026-01-02"));
    assert_eq!(row.ttft_ms, None);
}

#[tokio::test]
async fn unknown_model_row_has_tokens_and_no_cost() {
    let id = unique("chatcmpl");
    let model = unique("model-not-in-the-table");
    let upstream = openai_upstream(200, openai_reply(&id, &model), "application/json").await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post(&app, CHAT, chat_request(&model, false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;

    let row = the_usage_row(&test_db(), By::ResponseId, &id).await;
    assert_eq!(row.model.as_deref(), Some(model.as_str()));
    assert_eq!(tokens(&row), [Some(1_000), Some(50), Some(200), Some(100)]);
    assert_eq!((row.cost_micro_usd, row.price_date), (None, None));
}

#[tokio::test]
async fn upstream_429_row_is_completed_with_status_429_and_no_tokens() {
    let model = unique("model-429");
    let error = r#"{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}"#;
    let upstream = openai_upstream(429, error.to_owned(), "application/json").await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;

    let response = post(&app, CHAT, chat_request(&model, false)).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    body_within_3s(response).await;

    // An error reply names no model, so the row keeps the request's.
    let row = the_usage_row(&test_db(), By::Model, &model).await;
    assert_eq!((row.status, row.outcome.as_str()), (Some(429), "completed"));
    assert!(!row.streamed);
    assert_eq!(row.response_id, None);
    assert_eq!(tokens(&row), [None; 4]);
    assert_eq!((row.cost_micro_usd, row.price_date), (None, None));
}

#[tokio::test]
async fn unreachable_upstream_row_is_upstream_unavailable_502() {
    let model = unique("model-502");
    let config = Config {
        openai_base_url: format!("http://127.0.0.1:{}", closed_port().await),
        openai_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    };
    let app = TestApp::spawn_with(config).await;

    let response = post(&app, CHAT, chat_request(&model, false)).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);

    let row = the_usage_row(&test_db(), By::Model, &model).await;
    assert_eq!(
        (row.status, row.outcome.as_str()),
        (Some(502), "upstream_unavailable")
    );
    assert!(!row.streamed);
    assert_eq!(tokens(&row), [None; 4]);
    assert_eq!(row.cost_micro_usd, None);
}

#[tokio::test]
async fn client_disconnect_mid_stream_row_is_client_disconnected_with_status_200() {
    let id = unique("chatcmpl");
    let (release, gate) = mpsc::channel();
    let first = openai_chunk(
        &id,
        "test-gpt",
        r#"[{"index":0,"delta":{"role":"assistant","content":"Hi"},"finish_reason":null}]"#,
        "null",
    );
    let upstream = scripted_upstream(vec![
        Step::Send(SSE_HEAD.to_vec()),
        Step::Send(chunk(&first)),
        Step::Gate(gate),
    ]);
    let config = Config {
        openai_base_url: upstream,
        openai_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    };
    let app = TestApp::spawn_with(config).await;

    let mut response = post(&app, CHAT, chat_request("test-gpt", true)).await;
    assert_eq!(response.status(), StatusCode::OK);
    next_chunk(&mut response).await.expect("the first event");
    drop(response);

    let row = the_usage_row(&test_db(), By::ResponseId, &id).await;
    assert_eq!(
        (row.status, row.outcome.as_str()),
        (Some(200), "client_disconnected")
    );
    assert!(row.streamed);
    // The usage chunk never came.
    assert_eq!(tokens(&row), [None; 4]);
    assert_eq!(row.cost_micro_usd, None);
    assert!(row.ttft_ms.is_some(), "{row:?}");
    drop(release);
}

#[tokio::test]
async fn stream_cut_before_final_usage_has_no_cost() {
    let id = unique("msg");
    // The upstream sends message_start and one delta, then closes the
    // connection mid-stream: no message_delta, no message_stop.
    let upstream = scripted_upstream(vec![
        Step::Send(SSE_HEAD.to_vec()),
        Step::Send(chunk(anthropic_start(&id))),
        Step::Send(chunk(anthropic_delta())),
    ]);
    let config = Config {
        anthropic_base_url: upstream,
        anthropic_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    };
    let app = TestApp::spawn_with(config).await;

    let response = post(&app, MESSAGES, messages_request(true)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;

    let row = the_usage_row(&test_db(), By::ResponseId, &id).await;
    assert_eq!(
        (row.status, row.outcome.as_str()),
        (Some(200), "stream_interrupted")
    );
    // The latest counts the provider reported: message_start's.
    assert_eq!(tokens(&row), [Some(100), Some(1), Some(1_000), Some(200)]);
    assert_eq!((row.cost_micro_usd, row.price_date), (None, None));
}

#[tokio::test]
async fn client_disconnect_before_first_event_writes_a_row() {
    let model = unique("model-left-before-the-first-event");
    // The upstream answers with stream headers, then holds its first event.
    let (release, gate) = mpsc::channel();
    let (answered, upstream_answered) = oneshot::channel();
    let upstream = scripted_upstream(vec![
        Step::Send(SSE_HEAD.to_vec()),
        Step::Signal(answered),
        Step::Gate(gate),
    ]);
    let config = Config {
        openai_base_url: upstream,
        openai_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    };
    let app = TestApp::spawn_with(config).await;

    let request = raw_post(&app, CHAT, "", &chat_request(&model, true));
    send_and_leave(
        &app,
        request.as_bytes(),
        upstream_answered,
        Duration::from_millis(500),
    )
    .await;

    // The exchange guard was armed before the request went, so the row is
    // written although no response stream ever existed (review change 2).
    let row = the_usage_row(&test_db(), By::Model, &model).await;
    assert_eq!(
        (row.status, row.outcome.as_str()),
        (None, "client_disconnected")
    );
    assert!(row.streamed);
    assert_eq!(tokens(&row), [None; 4]);
    drop(release);
}

#[tokio::test]
async fn client_disconnect_while_a_whole_reply_is_read_writes_a_row() {
    let model = unique("model-left-mid-reply");
    // JSON headers and the start of a body, then the rest is held.
    let (release, gate) = mpsc::channel();
    let head =
        b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 100\r\n\r\n{\"id\":";
    let (answered, upstream_answered) = oneshot::channel();
    let upstream = scripted_upstream(vec![
        Step::Send(head.to_vec()),
        Step::Signal(answered),
        Step::Gate(gate),
    ]);
    let config = Config {
        openai_base_url: upstream,
        openai_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    };
    let app = TestApp::spawn_with(config).await;

    let request = raw_post(&app, CHAT, "", &chat_request(&model, false));
    send_and_leave(
        &app,
        request.as_bytes(),
        upstream_answered,
        Duration::from_millis(500),
    )
    .await;

    let row = the_usage_row(&test_db(), By::Model, &model).await;
    assert_eq!(
        (row.status, row.outcome.as_str()),
        (None, "client_disconnected")
    );
    assert!(!row.streamed);
    assert_eq!(tokens(&row), [None; 4]);
    drop(release);
}

#[tokio::test]
async fn postgres_down_returns_503_without_calling_upstream() {
    let upstream = upstream_never_called().await;
    let mut config = config_with_upstream(&upstream);
    config.database_url = format!(
        "postgres://gatekeeper:gatekeeper@127.0.0.1:{}/gatekeeper",
        closed_port().await
    )
    .into();
    let app = TestApp::spawn_without_key(config).await;
    // In the key's format, so the gateway has to look it up.
    let key = keys::generate();

    let response = app
        .keyless
        .post(app.url(CHAT))
        .header("content-type", "application/json")
        .bearer_auth(key.expose_secret())
        .body(chat_request("test-gpt", true))
        .send()
        .await
        .expect("send the request");

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_body(response).await["error"]["type"],
        "key_check_unavailable"
    );
}

#[tokio::test]
async fn a_stuck_usage_write_never_holds_a_reply() {
    // Its own database, so the lock below holds up no other test's rows.
    let (name, url) = fresh_db().await;
    let id = unique("chatcmpl");
    let events = openai_events(&id, "test-gpt");
    let upstream = openai_upstream(200, events.concat(), "text/event-stream").await;
    let mut config = config_with_upstream(&upstream);
    config.database_url = url.clone().into();
    let app = TestApp::spawn_with(config).await;
    // An open transaction holds the usage table, so the row's INSERT waits.
    let own = pool_for(&url);
    let mut lock = own.begin().await.expect("begin a transaction");
    sqlx::query("LOCK TABLE usage_events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("lock the usage table");

    let response = post(&app, CHAT, chat_request("test-gpt", true)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = body_within_3s(response).await;

    // Every event but the usage chunk Gatekeeper asked for itself.
    let expected = [&events[0], &events[1], &events[2], &events[4]].map(String::as_str);
    assert_eq!(String::from_utf8_lossy(&body), expected.concat());
    // The row was waiting, not lost: it lands once the lock goes.
    lock.rollback().await.expect("release the lock");
    let row = the_usage_row(&own, By::ResponseId, &id).await;
    assert_eq!(row.outcome, "completed");

    own.close().await;
    sqlx::query(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
        .execute(&test_db())
        .await
        .expect("drop the test database");
}

#[tokio::test]
async fn usage_rows_name_their_team_and_key() {
    let db = test_db();
    let id = unique("chatcmpl");
    let upstream = openai_upstream(200, openai_reply(&id, "test-gpt"), "application/json").await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    let anthropic_id = unique("msg");
    let anthropic = anthropic_upstream(anthropic_reply(&anthropic_id), "application/json").await;
    let anthropic_app = TestApp::spawn_with(config_with_anthropic_upstream(&anthropic)).await;

    let response = post(&app, CHAT, chat_request("test-gpt", false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;
    let response = post(&anthropic_app, MESSAGES, messages_request(false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;

    let row = the_usage_row(&db, By::ResponseId, &id).await;
    assert_eq!(
        (row.team_id, row.key_id),
        (Some(app.key().team_id), Some(app.key().key_id))
    );
    let row = the_usage_row(&db, By::ResponseId, &anthropic_id).await;
    assert_eq!(
        (row.team_id, row.key_id),
        (
            Some(anthropic_app.key().team_id),
            Some(anthropic_app.key().key_id)
        )
    );
}

#[tokio::test]
async fn refused_requests_write_no_row() {
    // Its own database, so the count below sees only this test's rows
    // (review change 4).
    let (name, url) = fresh_db().await;

    let id = unique("chatcmpl");
    let upstream = openai_upstream(200, openai_reply(&id, "test-gpt"), "application/json").await;
    let mut config = config_with_upstream(&upstream);
    config.database_url = url.clone().into();
    config.openai_max_body_mib = 1;
    let app = TestApp::spawn_with(config).await;
    let own = pool_for(&url);
    // A key no database holds, and a key of this database that was revoked.
    let unknown = keys::generate();
    let team = unique("team");
    keys::create_team(&own, &team)
        .await
        .expect("make a second team");
    let revoked = keys::create_key(&own, &team, Limits::default())
        .await
        .expect("make a second key");
    keys::revoke(&own, revoked.id)
        .await
        .expect("revoke the second key");
    // A key whose one request a minute goes on a refusal that comes after
    // the limit step, so its next request is over the limit.
    let limited = keys::create_key(
        &own,
        &team,
        Limits {
            per_minute: Some(1),
            burst: Some(1),
        },
    )
    .await
    .expect("make a third key");

    // Gatekeeper's own refusals, none of which reaches a provider: a foreign
    // Host, a body that is not JSON, no Gatekeeper key, an unknown key, a
    // revoked key, a body over the limit, an Anthropic route with no
    // provider key configured (twice: the second time with the limited key,
    // which spends its token there), a request over its key's rate limit,
    // and a body that cannot be read.
    let request = chat_request("test-gpt", false);
    let foreign = format!("evil.example:{}", app.addr.port());
    let keyless = |key: Option<&str>| {
        let request = app
            .keyless
            .post(app.url(CHAT))
            .header("content-type", "application/json")
            .body(chat_request("test-gpt", false));
        match key {
            Some(key) => request.bearer_auth(key),
            None => request,
        }
    };
    let refusals = [
        (keyless(None), StatusCode::UNAUTHORIZED),
        (
            keyless(Some(unknown.expose_secret())),
            StatusCode::UNAUTHORIZED,
        ),
        (
            keyless(Some(revoked.key.expose_secret())),
            StatusCode::UNAUTHORIZED,
        ),
        (
            app.client
                .post(app.url(CHAT))
                .header("host", &foreign)
                .header("content-type", "application/json")
                .body(request.clone()),
            StatusCode::FORBIDDEN,
        ),
        (
            app.client
                .post(app.url(CHAT))
                .header("content-type", "text/plain")
                .body(request.clone()),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
        (
            app.client
                .post(app.url(CHAT))
                .header("content-type", "application/json")
                .body(vec![b' '; 1024 * 1024 + 1]),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
        (
            app.client
                .post(app.url(MESSAGES))
                .header("content-type", "application/json")
                .header("anthropic-version", VERSION)
                .body(messages_request(false)),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            app.keyless
                .post(app.url(MESSAGES))
                .header("content-type", "application/json")
                .header("anthropic-version", VERSION)
                .bearer_auth(limited.key.expose_secret())
                .body(messages_request(false)),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            keyless(Some(limited.key.expose_secret())),
            StatusCode::TOO_MANY_REQUESTS,
        ),
    ];
    for (refused, status) in refusals {
        let response = refused.send().await.expect("send the request");
        assert_eq!(response.status(), status);
    }
    let unreadable = raw_post(&app, CHAT, "transfer-encoding: chunked\r\n", "")
        .replace("content-length: 0\r\n", "")
        + "zz\r\n";
    assert_eq!(raw_status(&app, &unreadable).await, 400);

    // Then one request that goes upstream. One task writes the rows in the
    // order the exchanges end, so once this row is there, a row from any
    // refused request would be too: this row is what lets the test fail.
    let response = post(&app, CHAT, request).await;
    assert_eq!(response.status(), StatusCode::OK);
    body_within_3s(response).await;
    the_usage_row(&own, By::ResponseId, &id).await;
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM usage_events")
        .fetch_one(&own)
        .await
        .expect("count the rows");
    assert_eq!(rows, 1, "only the request that went upstream has a row");

    own.close().await;
    sqlx::query(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
        .execute(&test_db())
        .await
        .expect("drop the test database");
}
