use std::{
    io::{ErrorKind, Read, Write},
    net::SocketAddr,
    sync::mpsc,
    thread,
    time::Duration,
};

use gatekeeper::config::Config;
use tokio::net::TcpListener;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};

/// Appended to assertions that need the local stack, so a red test says how
/// to fix it instead of skipping (S0 plan, answer 4).
pub const START_THE_STACK: &str = "Is the local stack up? Start it with: docker compose -f deploy/docker-compose.yml up -d --wait";

/// A made-up provider key: tests never hold a real one (Rule 6).
pub const TEST_PROVIDER_KEY: &str = "sk-test-not-a-real-key";

/// Settings for a test gateway: the defaults, which point at the compose
/// stack, except the OpenAI upstream. That goes to a closed local port, so a
/// test that forgets its mock can never reach the real provider (Rule 6).
pub fn test_config() -> Config {
    Config {
        openai_base_url: "http://127.0.0.1:9".into(),
        ..Config::default()
    }
}

/// Settings whose OpenAI upstream is `upstream`, with the made-up key.
pub fn config_with_upstream(upstream: &MockServer) -> Config {
    Config {
        openai_base_url: upstream.uri(),
        openai_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    }
}

/// A gateway serving on a random local port, and a client to call it.
pub struct TestApp {
    pub addr: SocketAddr,
    pub client: reqwest::Client,
}

impl TestApp {
    pub async fn spawn() -> Self {
        Self::spawn_with(test_config()).await
    }

    pub async fn spawn_with(mut config: Config) -> Self {
        // Bound before the server task starts, so requests queue on the
        // socket instead of racing the startup. Bound before the gateway is
        // built too, so it knows its real port: the Host guard accepts only
        // that one.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a free local port");
        let addr = listener.local_addr().expect("read the bound address");
        config.listen_addr = addr;
        let app = gatekeeper::app(config).expect("the test settings build a gateway");
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve the test gateway");
        });
        // No proxy: a proxy set in the environment must not see test traffic.
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build the test client");
        Self { addr, client }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }
}

/// An upstream that must not be called. wiremock checks `expect(0)` when it
/// drops at the end of the test.
pub async fn upstream_never_called() -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&upstream)
        .await;
    upstream
}

/// One step of a scripted upstream's reply.
pub enum Step {
    /// Write these bytes to the gateway.
    Send(Vec<u8>),
    /// Do nothing for this long.
    Wait(Duration),
    /// Wait until the test opens the gate: sends on it, or drops its end.
    Gate(mpsc::Receiver<()>),
    /// Wait up to 3 s for the gateway to close the connection, then report
    /// whether it did.
    AwaitClose(mpsc::Sender<bool>),
}

/// An upstream on a raw socket that reads one request whole, then answers by
/// following `steps`: for replies wiremock cannot pace, as it sends each
/// reply whole. Returns its base URL.
pub fn scripted_upstream(steps: Vec<Step>) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a free local port");
    let addr = listener.local_addr().expect("read the bound address");
    thread::spawn(move || {
        let Ok((mut socket, _)) = listener.accept() else {
            return;
        };
        read_request(&mut socket);
        for step in steps {
            match step {
                Step::Send(bytes) => {
                    if socket.write_all(&bytes).is_err() {
                        return;
                    }
                }
                Step::Wait(duration) => thread::sleep(duration),
                Step::Gate(gate) => {
                    let _ = gate.recv();
                }
                Step::AwaitClose(report) => {
                    let _ = report.send(closed_within(&mut socket, Duration::from_secs(3)));
                }
            }
        }
    });
    format!("http://{addr}")
}

/// True when the gateway closes the connection within `limit`: a read sees
/// the end of the stream, or a reset.
fn closed_within(socket: &mut std::net::TcpStream, limit: Duration) -> bool {
    if socket.set_read_timeout(Some(limit)).is_err() {
        return false;
    }
    let mut buffer = [0; 1024];
    loop {
        match socket.read(&mut buffer) {
            Ok(0) => return true,
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::ConnectionReset => return true,
            // Timed out: the connection is still open.
            Err(_) => return false,
        }
    }
}

/// Reads one request: the head up to its blank line, then `content-length`
/// bytes of body.
fn read_request(socket: &mut std::net::TcpStream) {
    let mut request = Vec::new();
    let mut buffer = [0; 8192];
    let head_end = loop {
        if let Some(end) = request.windows(4).position(|four| four == b"\r\n\r\n") {
            break end + 4;
        }
        match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(read) => request.extend_from_slice(&buffer[..read]),
        }
    };
    let head = String::from_utf8_lossy(&request[..head_end]).to_ascii_lowercase();
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0);
    let mut received = request.len() - head_end;
    while received < length {
        match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(read) => received += read,
        }
    }
}

/// A local port with nothing listening on it: bound to get a free number,
/// then released when the listener drops.
pub async fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a free local port");
    listener
        .local_addr()
        .expect("read the bound address")
        .port()
}

/// Reads a response body as JSON, failing the test if it is not JSON.
pub async fn json_body(response: reqwest::Response) -> serde_json::Value {
    let bytes = response.bytes().await.expect("read the body");
    serde_json::from_slice(&bytes).expect("the body is JSON")
}
