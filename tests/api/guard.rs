//! The O13 guards on the provider routes. A request with a foreign `Host` or a
//! body that is not JSON is refused before the body is read, and the upstream
//! never sees it.

use std::time::Duration;

use reqwest::StatusCode;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

use crate::helpers::{TestApp, config_with_upstream, json_body, upstream_never_called};

const CHAT: &str = "/openai/v1/chat/completions";
const REQUEST: &str = r#"{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Say hi"}]}"#;

/// A gateway whose upstream fails the test if it is called.
async fn guarded_app() -> (TestApp, MockServer) {
    let upstream = upstream_never_called().await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    (app, upstream)
}

async fn post_with(app: &TestApp, headers: &[(&str, &str)]) -> reqwest::Response {
    let mut request = app.client.post(app.url(CHAT)).body(REQUEST);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.send().await.expect("call chat completions")
}

async fn assert_refused(response: reqwest::Response, status: StatusCode, kind: &str) {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(json_body(response).await["error"]["type"], kind);
}

/// Sends `head`, a request line and headers with no body, on a new
/// connection and returns the response's status code. For requests reqwest
/// cannot shape: an absolute-form request line, a repeated `Host`, or a body
/// that is announced but never sent.
async fn raw_status(app: &TestApp, head: &str) -> u16 {
    let mut socket = TcpStream::connect(app.addr)
        .await
        .expect("connect to the gateway");
    socket
        .write_all(head.as_bytes())
        .await
        .expect("send the request head");
    let mut response = Vec::new();
    let mut buffer = [0; 1024];
    while !response.windows(2).any(|pair| pair == b"\r\n") {
        let read = tokio::time::timeout(Duration::from_secs(3), socket.read(&mut buffer))
            .await
            .expect("an answer within 3 s")
            .expect("read the response");
        assert!(
            read > 0,
            "the gateway closed the connection without answering"
        );
        response.extend_from_slice(&buffer[..read]);
    }
    let status_line = String::from_utf8_lossy(&response);
    status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("an HTTP status line")
}

#[tokio::test]
async fn text_plain_post_returns_415_without_calling_upstream() {
    let (app, _upstream) = guarded_app().await;

    for content_type in ["text/plain", "text/plain;charset=UTF-8"] {
        let response = post_with(&app, &[("content-type", content_type)]).await;

        assert_refused(
            response,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
        )
        .await;
    }
}

#[tokio::test]
async fn form_posts_return_415_without_calling_upstream() {
    let (app, _upstream) = guarded_app().await;

    for content_type in [
        "application/x-www-form-urlencoded",
        "multipart/form-data; boundary=x",
    ] {
        let response = post_with(&app, &[("content-type", content_type)]).await;

        assert_refused(
            response,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
        )
        .await;
    }
}

#[tokio::test]
async fn missing_content_type_returns_415_without_calling_upstream() {
    let (app, _upstream) = guarded_app().await;

    let response = post_with(&app, &[]).await;

    assert_refused(
        response,
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "unsupported_media_type",
    )
    .await;
}

#[tokio::test]
async fn foreign_host_returns_403_without_calling_upstream() {
    let (app, _upstream) = guarded_app().await;
    let host = format!("evil.example:{}", app.addr.port());

    let response = post_with(
        &app,
        &[("content-type", "application/json"), ("host", &host)],
    )
    .await;

    assert_refused(response, StatusCode::FORBIDDEN, "host_not_allowed").await;
}

#[tokio::test]
async fn wrong_port_returns_403_without_calling_upstream() {
    let (app, _upstream) = guarded_app().await;
    let port = app.addr.port();
    let other_port = if port == u16::MAX { port - 1 } else { port + 1 };
    let host = format!("localhost:{other_port}");

    let response = post_with(
        &app,
        &[("content-type", "application/json"), ("host", &host)],
    )
    .await;

    assert_refused(response, StatusCode::FORBIDDEN, "host_not_allowed").await;
}

#[tokio::test]
async fn forwarded_headers_cannot_override_the_host_check() {
    let (app, _upstream) = guarded_app().await;
    let port = app.addr.port();
    let foreign = format!("evil.example:{port}");
    let local = format!("localhost:{port}");
    let forwarded = format!("host={local}");

    // A guard that trusts either forwarding header lets this through.
    let response = post_with(
        &app,
        &[
            ("content-type", "application/json"),
            ("host", &foreign),
            ("x-forwarded-host", &local),
            ("forwarded", &forwarded),
        ],
    )
    .await;

    assert_refused(response, StatusCode::FORBIDDEN, "host_not_allowed").await;
}

#[tokio::test]
async fn loopback_hosts_are_accepted() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
        .expect(4)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    let port = app.addr.port();

    for host in [
        format!("localhost:{port}"),
        format!("LOCALHOST:{port}"),
        format!("127.0.0.1:{port}"),
        format!("[::1]:{port}"),
    ] {
        let response = post_with(
            &app,
            &[
                ("content-type", "application/json; charset=utf-8"),
                ("host", &host),
            ],
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK, "{host}");
    }
}

#[tokio::test]
async fn guards_answer_before_the_body_is_read() {
    let (app, _upstream) = guarded_app().await;
    let port = app.addr.port();
    // Each request announces a body it never sends: a gateway that read the
    // body first would wait for it, and the 3 s limit in raw_status fails.
    let foreign_host = format!(
        "POST {CHAT} HTTP/1.1\r\nhost: evil.example:{port}\r\ncontent-type: text/plain\r\ncontent-length: 1000000\r\nconnection: close\r\n\r\n"
    );
    let text_body = format!(
        "POST {CHAT} HTTP/1.1\r\nhost: localhost:{port}\r\ncontent-type: text/plain\r\ncontent-length: 1000000\r\nconnection: close\r\n\r\n"
    );

    // The Host check comes first, then the media type.
    assert_eq!(raw_status(&app, &foreign_host).await, 403);
    assert_eq!(raw_status(&app, &text_body).await, 415);
}

#[tokio::test]
async fn absolute_form_request_line_must_name_a_local_host_too() {
    let (app, _upstream) = guarded_app().await;
    let port = app.addr.port();
    let head = format!(
        "POST http://evil.example:{port}{CHAT} HTTP/1.1\r\nhost: localhost:{port}\r\ncontent-type: application/json\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    );

    assert_eq!(raw_status(&app, &head).await, 403);
}

#[tokio::test]
async fn a_repeated_host_header_returns_403() {
    let (app, _upstream) = guarded_app().await;
    let port = app.addr.port();
    let head = format!(
        "POST {CHAT} HTTP/1.1\r\nhost: localhost:{port}\r\nhost: evil.example:{port}\r\ncontent-type: application/json\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    );

    assert_eq!(raw_status(&app, &head).await, 403);
}
