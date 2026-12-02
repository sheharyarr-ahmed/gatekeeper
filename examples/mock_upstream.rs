//! A local stand-in for both providers, for demos. `cargo run --example
//! mock_upstream` serves `127.0.0.1:9000` and paces its streams one event per
//! second, so `curl -N` through Gatekeeper shows each event arrive as it is
//! sent. It never calls a real provider, and a gateway pointed at it needs
//! only fake keys (O14). The tests do not use it: they gate their upstreams
//! with a channel instead, so they have no timing races.
//!
//! - `POST /v1/chat/completions`: a chat completion on `gpt-6-luna`. With
//!   `"stream": true`, one chunk per second: the role, five words, the finish,
//!   the usage chunk when `stream_options.include_usage` is true (Gatekeeper
//!   asks for it), then `[DONE]`. Without it, one JSON reply. Replies and
//!   chunks carry `"service_tier":"default"`, so their usage rows are priced.
//! - `POST /v1/messages`: a message on `claude-haiku-5-5`. With
//!   `"stream": true`, Anthropic's event flow with one content delta per
//!   second; without it, one JSON reply.
//!
//! It prints one line when it starts and one for every request it gets, so a
//! request Gatekeeper refuses never shows up here.

use std::{
    convert::Infallible,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    Router,
    body::{Body, Bytes},
    http::{Method, StatusCode, Uri, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use futures_core::Stream;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};

const ADDR: &str = "127.0.0.1:9000";
const PACE: Duration = Duration::from_secs(1);
const WORDS: [&str; 5] = ["Hello", " from", " the", " local", " mock."];
/// Reply ids count up from 1 in each run.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let app = Router::new()
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/messages", post(messages))
        .fallback(unknown);
    let listener = TcpListener::bind(ADDR).await?;
    println!("mock upstream on http://{ADDR}: POST /v1/chat/completions, POST /v1/messages");
    axum::serve(listener, app).await
}

/// The flags a request sets, read leniently: a body that is not JSON counts
/// as asking for neither.
fn flags(body: &[u8]) -> (bool, bool) {
    let request: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let stream = request["stream"] == true;
    let include_usage = request["stream_options"]["include_usage"] == true;
    (stream, include_usage)
}

async fn chat_completions(body: Bytes) -> Response {
    let (stream, include_usage) = flags(&body);
    let id = format!("chatcmpl-mock-{}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
    let usage = json!({
        "prompt_tokens": 12,
        "completion_tokens": 5,
        "total_tokens": 17,
        "prompt_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 0}
    });
    if !stream {
        println!("POST /v1/chat/completions: whole reply {id}");
        return json_reply(json!({
            "id": id,
            "object": "chat.completion",
            "created": 1_764_633_600,
            "model": "gpt-6-luna",
            "service_tier": "default",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": WORDS.concat()},
                "finish_reason": "stop"
            }],
            "usage": usage
        }));
    }
    println!(
        "POST /v1/chat/completions: stream {id}, usage chunk {}",
        if include_usage {
            "asked for"
        } else {
            "not asked for"
        }
    );
    // With include_usage, every chunk but the usage chunk carries
    // "usage": null (O1).
    let chunk = |delta: Value, finish: Value| {
        let mut chunk = json!({
            "id": id,
            "object": "chat.completion.chunk",
            "created": 1_764_633_600,
            "model": "gpt-6-luna",
            "service_tier": "default",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]
        });
        if include_usage {
            chunk["usage"] = Value::Null;
        }
        data(&chunk)
    };
    let mut events = vec![chunk(
        json!({"role": "assistant", "content": ""}),
        Value::Null,
    )];
    events.extend(
        WORDS
            .iter()
            .map(|word| chunk(json!({"content": word}), Value::Null)),
    );
    events.push(chunk(json!({}), json!("stop")));
    if include_usage {
        events.push(data(&json!({
            "id": id,
            "object": "chat.completion.chunk",
            "created": 1_764_633_600,
            "model": "gpt-6-luna",
            "service_tier": "default",
            "choices": [],
            "usage": usage
        })));
    }
    events.push(Bytes::from_static(b"data: [DONE]\n\n"));
    // One chunk per second, the first at once.
    let paced = events
        .into_iter()
        .enumerate()
        .map(|(i, event)| (if i == 0 { Duration::ZERO } else { PACE }, event))
        .collect();
    event_stream(paced)
}

async fn messages(body: Bytes) -> Response {
    let (stream, _) = flags(&body);
    let id = format!("msg_mock_{}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
    if !stream {
        println!("POST /v1/messages: whole reply {id}");
        return json_reply(json!({
            "id": id,
            "type": "message",
            "role": "assistant",
            "model": "claude-haiku-5-5",
            "content": [{"type": "text", "text": WORDS.concat()}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {
                "input_tokens": 12,
                "cache_creation_input_tokens": 0,
                "cache_read_input_tokens": 0,
                "output_tokens": 5,
                "service_tier": "standard"
            }
        }));
    }
    println!("POST /v1/messages: stream {id}");
    let mut events = vec![
        (
            Duration::ZERO,
            named(
                "message_start",
                &json!({
                    "type": "message_start",
                    "message": {
                        "id": id,
                        "type": "message",
                        "role": "assistant",
                        "content": [],
                        "model": "claude-haiku-5-5",
                        "stop_reason": null,
                        "stop_sequence": null,
                        "usage": {
                            "input_tokens": 12,
                            "cache_creation_input_tokens": 0,
                            "cache_read_input_tokens": 0,
                            "output_tokens": 1,
                            "service_tier": "standard"
                        }
                    }
                }),
            ),
        ),
        (
            Duration::ZERO,
            named(
                "content_block_start",
                &json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "text", "text": ""}
                }),
            ),
        ),
        (Duration::ZERO, named("ping", &json!({"type": "ping"}))),
    ];
    // One content delta per second; the rest goes out with its neighbour.
    events.extend(WORDS.iter().map(|word| {
        let delta = json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": word}
        });
        (PACE, named("content_block_delta", &delta))
    }));
    events.extend([
        (
            Duration::ZERO,
            named(
                "content_block_stop",
                &json!({"type": "content_block_stop", "index": 0}),
            ),
        ),
        (
            Duration::ZERO,
            named(
                "message_delta",
                &json!({
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                    "usage": {"output_tokens": 5}
                }),
            ),
        ),
        (
            Duration::ZERO,
            named("message_stop", &json!({"type": "message_stop"})),
        ),
    ]);
    event_stream(events)
}

async fn unknown(method: Method, uri: Uri) -> StatusCode {
    println!("{method} {uri}: no such route, answered 404");
    StatusCode::NOT_FOUND
}

fn json_reply(body: Value) -> Response {
    ([(CONTENT_TYPE, "application/json")], body.to_string()).into_response()
}

/// An OpenAI-style event: one `data:` line.
fn data(json: &Value) -> Bytes {
    Bytes::from(format!("data: {json}\n\n"))
}

/// An Anthropic-style event: its name, then its data.
fn named(name: &str, json: &Value) -> Bytes {
    Bytes::from(format!("event: {name}\ndata: {json}\n\n"))
}

/// Streams `events` as server-sent events, each sent after its wait. A task
/// writes them into a channel; when the client leaves, the body and the
/// channel's receiver are dropped, and the task stops at its next send.
fn event_stream(events: Vec<(Duration, Bytes)>) -> Response {
    let (sender, receiver) = mpsc::channel(1);
    tokio::spawn(async move {
        for (wait, event) in events {
            tokio::time::sleep(wait).await;
            if sender.send(event).await.is_err() {
                return;
            }
        }
    });
    (
        [(CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(Events(receiver)),
    )
        .into_response()
}

/// The channel's receiving end as the stream a body reads.
struct Events(mpsc::Receiver<Bytes>);

impl Stream for Events {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx).map(|event| event.map(Ok))
    }
}
