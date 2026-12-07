//! What reaches the log (O17): the startup lines, the request line and an
//! upstream error, each searched for a marker that must never be there. Each
//! test also has a control half, lines that must be there, so an empty
//! capture cannot pass.

use std::time::Duration;

use gatekeeper::{
    config::Config,
    keys::{self, Limits},
};
use secrecy::ExposeSecret;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};

use crate::helpers::{
    TEST_PROVIDER_KEY, TestApp, capture_logs, closed_port, config_with_upstream, raw_post,
    raw_status, test_config, test_db, unique,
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

#[tokio::test]
async fn no_key_or_hash_reaches_the_log() {
    let upstream = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(r#"{"id":"chatcmpl-logs"}"#, "application/json"),
        )
        .expect(2)
        .mount(&upstream)
        .await;
    let app = TestApp::spawn_with(config_with_upstream(&upstream)).await;
    // A key of its own, with a burst of 2 that refills once a minute: the
    // two accepted requests empty it.
    let db = test_db();
    let team = unique("team");
    let team_id = keys::create_team(&db, &team).await.expect("make a team");
    let created = keys::create_key(
        &db,
        &team,
        Limits {
            per_minute: Some(1),
            burst: Some(2),
        },
    )
    .await
    .expect("make a key");
    let key = created.key.expose_secret();
    let bearer = format!("authorization: Bearer {key}\r\n");
    let unknown = keys::generate();
    let unknown = unknown.expose_secret();
    // A key's length and prefix, but its last character is not a letter or
    // a digit.
    let malformed = format!("{}-", &unknown[..unknown.len() - 1]);
    let (captured, _guard) = capture_logs();

    // 1 and 2: accepted, with the key in each header.
    assert_eq!(status_of(&app, &chat(&app, CHAT, &bearer)).await, 200);
    let api_key = format!("x-api-key: {key}\r\n");
    assert_eq!(status_of(&app, &chat(&app, CHAT, &api_key)).await, 200);
    // 3 and 4: a key no database holds, and a malformed one.
    for value in [unknown, malformed.as_str()] {
        let header = format!("authorization: Bearer {value}\r\n");
        assert_eq!(status_of(&app, &chat(&app, CHAT, &header)).await, 401);
    }
    // 5: over the limit.
    assert_eq!(status_of(&app, &chat(&app, CHAT, &bearer)).await, 429);
    // 6: in a query string, and in the path of an unknown route.
    let in_query = format!("{CHAT}?key={key}");
    assert_eq!(status_of(&app, &chat(&app, &in_query, &bearer)).await, 429);
    let in_path = format!(
        "GET /{key} HTTP/1.1\r\nhost: {}\r\nconnection: close\r\n\r\n",
        app.addr
    );
    assert_eq!(status_of(&app, &in_path).await, 404);
    // 7: revoked, then used again.
    keys::revoke(&db, created.id).await.expect("revoke the key");
    assert_eq!(status_of(&app, &chat(&app, CHAT, &bearer)).await, 401);

    // No assertion prints the capture: it is what is being searched for keys.
    let logged = captured.text();
    for expected in [
        format!("team_id={team_id}"),
        format!("key_id={}", created.id),
        "upstream exchange ended".to_owned(),
        r#"reason="unknown""#.to_owned(),
        r#"reason="malformed""#.to_owned(),
        r#"reason="over_limit""#.to_owned(),
        r#"reason="revoked""#.to_owned(),
        LOG_CRATE_LINE.to_owned(),
    ] {
        assert!(
            logged.contains(&expected),
            "missing {expected:?} from the capture"
        );
    }
    let hash = keys::hash(key);
    for (what, value) in [
        ("the key", key.to_owned()),
        ("its hash in lower-case hex", hex(&hash, false)),
        ("its hash in upper-case hex", hex(&hash, true)),
        ("its hash in base64", base64(&hash, false)),
        ("its hash in URL-safe base64", base64(&hash, true)),
        ("its hash as Rust prints a byte array", format!("{hash:?}")),
        ("its display prefix", keys::display_prefix(key).to_owned()),
        ("the unknown key", unknown.to_owned()),
        ("the malformed key", malformed.clone()),
        ("the provider key", TEST_PROVIDER_KEY.to_owned()),
    ] {
        assert!(!logged.contains(&value), "{what} is in the capture");
    }
}

#[test]
fn the_log_test_searches_for_the_right_encodings() {
    assert_eq!(hex(&[0x0a, 0xbc], false), "0abc");
    assert_eq!(hex(&[0x0a, 0xbc], true), "0ABC");
    // RFC 4648's examples, without the padding.
    for (bytes, encoded) in [
        (&b"f"[..], "Zg"),
        (b"fo", "Zm8"),
        (b"foo", "Zm9v"),
        (b"foob", "Zm9vYg"),
        (b"fooba", "Zm9vYmE"),
        (b"foobar", "Zm9vYmFy"),
    ] {
        assert_eq!(base64(bytes, false), encoded);
    }
    assert_eq!(base64(&[0xfb, 0xff], false), "+/8");
    assert_eq!(base64(&[0xfb, 0xff], true), "-_8");
}

/// The chat request to `target`, written out by hand with `headers`, each
/// ending in CRLF. Not the test's reqwest client: the gateway's connection
/// to the upstream is then the only one reqwest opens.
fn chat(app: &TestApp, target: &str, headers: &str) -> String {
    format!(
        "POST {target} HTTP/1.1\r\nhost: {}\r\ncontent-type: application/json\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{REQUEST}",
        app.addr,
        REQUEST.len()
    )
}

/// Sends `request` and reads the whole answer, which `connection: close`
/// ends, so the gateway has logged all it will about the request.
async fn status_of(app: &TestApp, request: &str) -> u16 {
    let mut socket = TcpStream::connect(app.addr)
        .await
        .expect("connect to the gateway");
    socket
        .write_all(request.as_bytes())
        .await
        .expect("send the request");
    let mut answer = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), socket.read_to_end(&mut answer))
        .await
        .expect("the whole answer within 3 s")
        .expect("read the answer");
    String::from_utf8_lossy(&answer)
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("an HTTP status line")
}

/// `bytes` in hex, two digits each.
fn hex(bytes: &[u8], upper: bool) -> String {
    bytes
        .iter()
        .map(|byte| {
            if upper {
                format!("{byte:02X}")
            } else {
                format!("{byte:02x}")
            }
        })
        .collect()
}

/// `bytes` in base64 without the padding, which a search does not need:
/// each padded form starts with the unpadded one.
fn base64(bytes: &[u8], url_safe: bool) -> String {
    let alphabet: &[u8; 64] = if url_safe {
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    } else {
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
    };
    let mut encoded = String::new();
    for chunk in bytes.chunks(3) {
        let group = chunk.iter().enumerate().fold(0_u32, |group, (at, &byte)| {
            group | (u32::from(byte) << (16 - 8 * at))
        });
        for at in 0..=chunk.len() {
            let index = (group >> (18 - 6 * at)) & 63;
            encoded.push(char::from(alphabet[index as usize]));
        }
    }
    encoded
}
