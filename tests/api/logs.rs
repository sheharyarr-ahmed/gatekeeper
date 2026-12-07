//! What reaches the log (O17): the startup lines, the request line and an
//! upstream error, each searched for a marker that must never be there. Each
//! test also has a control half, lines that must be there, so an empty
//! capture cannot pass.

use gatekeeper::config::Config;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};

use crate::helpers::{
    TEST_PROVIDER_KEY, TestApp, capture_logs, closed_port, config_with_upstream, raw_post,
    raw_status, test_config,
};

const CHAT: &str = "/openai/v1/chat/completions";
const REQUEST: &str = r#"{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Say hi"}]}"#;

/// reqwest logs this whenever it opens a connection, and it logs only
/// through the `log` crate: the line reaches the capture only because
/// LogTracer forwards it (review change 1).
const LOG_CRATE_LINE: &str = "starting new connection";

#[tokio::test]
async fn startup_logs_each_upstream_without_path_or_secrets() {
    let marker = "marker-not-a-secret-startup-3f9a";
    let config = Config {
        openai_base_url: format!("http://127.0.0.1:9/{marker}/openai"),
        anthropic_base_url: format!("http://[::1]:9/{marker}"),
        ..test_config()
    };
    let (captured, _guard) = capture_logs();

    let _gateway = gatekeeper::app(config).expect("the test settings build a gateway");

    let logged = captured.text();
    for line in [
        r#"upstream configured provider="openai" scheme="http" host="127.0.0.1" port=9"#,
        r#"upstream configured provider="anthropic" scheme="http" host="[::1]" port=9"#,
    ] {
        assert!(logged.contains(line), "missing {line:?} in:\n{logged}");
    }
    assert!(!logged.contains(marker), "{logged}");
}

#[tokio::test]
async fn the_request_log_names_the_route_and_never_the_uri() {
    let marker = "marker-not-a-secret-uri-81d4";
    let upstream = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(r#"{"id":"chatcmpl-logs"}"#, "application/json"),
        )
        .expect(1)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    let (captured, _guard) = capture_logs();

    // Raw requests, not the test's reqwest client: the gateway's connection
    // to the upstream is then the only one reqwest opens, so the line from
    // the `log` crate comes from the request path.
    let provider_route = raw_post(&app, &format!("{CHAT}?key={marker}"), "", REQUEST);
    assert_eq!(raw_status(&app, &provider_route).await, 200);
    let unknown_route = format!("GET /{marker} HTTP/1.1\r\nhost: {}\r\n\r\n", app.addr);
    assert_eq!(raw_status(&app, &unknown_route).await, 404);

    let logged = captured.text();
    for expected in [
        format!("route={CHAT}"),
        "route=unmatched".to_owned(),
        LOG_CRATE_LINE.to_owned(),
    ] {
        assert!(
            logged.contains(&expected),
            "missing {expected:?} in:\n{logged}"
        );
    }
    assert!(!logged.contains(marker), "{logged}");
}

#[tokio::test]
async fn an_upstream_error_log_leaves_out_the_url() {
    let marker = "marker-not-a-secret-url-c06b";
    let port = closed_port().await;
    let config = Config {
        openai_base_url: format!("http://127.0.0.1:{port}/{marker}"),
        openai_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    };
    let app = TestApp::spawn_with(config).await;
    let (captured, _guard) = capture_logs();

    let request = raw_post(&app, CHAT, "", REQUEST);
    assert_eq!(raw_status(&app, &request).await, 502);

    let logged = captured.text();
    for expected in ["upstream call failed", LOG_CRATE_LINE] {
        assert!(
            logged.contains(expected),
            "missing {expected:?} in:\n{logged}"
        );
    }
    assert!(!logged.contains(marker), "{logged}");
}
