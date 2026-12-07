use std::{
    io::{self, ErrorKind, Read, Write},
    net::SocketAddr,
    sync::{
        Arc, Mutex, Once,
        atomic::{AtomicU32, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use gatekeeper::{
    config::Config,
    keys::{self, Limits},
    telemetry::{GATEWAY_LOG_DEFAULT, log_filter},
};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use secrecy::{ExposeSecret, SecretString};
use sqlx::{AssertSqlSafe, PgPool, postgres::PgPoolOptions};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};

/// Appended to assertions that need the local stack, so a red test says how
/// to fix it instead of skipping (S0 plan, answer 4).
pub const START_THE_STACK: &str = "Is the local stack up? Start it with: docker compose -f deploy/docker-compose.yml up -d --wait";

/// A made-up provider key: tests never hold a real one (Rule 6).
pub const TEST_PROVIDER_KEY: &str = "sk-test-not-a-real-key";

/// Settings for a test gateway: the defaults, which point at the compose
/// stack, except the upstreams and the prices. Both upstreams go to a closed
/// local port, so a test that forgets its mock can never reach a real
/// provider (Rule 6). Prices come from the test fixture, so a real price
/// change never breaks a test; its path is absolute, so a test that moves
/// the process directory cannot hide it.
pub fn test_config() -> Config {
    Config {
        openai_base_url: "http://127.0.0.1:9".into(),
        anthropic_base_url: "http://127.0.0.1:9".into(),
        prices_file: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/prices.toml").into(),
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

/// Settings whose Anthropic upstream is `upstream`, with the made-up key.
pub fn config_with_anthropic_upstream(upstream: &MockServer) -> Config {
    Config {
        anthropic_base_url: upstream.uri(),
        anthropic_api_key: Some(TEST_PROVIDER_KEY.into()),
        ..test_config()
    }
}

/// The limits of the key a test gateway's client sends: the highest a key
/// may have, so no test meets them by accident.
const TEST_KEY_LIMITS: Limits = Limits {
    per_minute: Some(60_000_000),
    burst: Some(1_000_000),
};

/// A gateway serving on a random local port, and clients to call it.
pub struct TestApp {
    pub addr: SocketAddr,
    /// Sends the gateway's test key as `Authorization: Bearer`, when it was
    /// made with one.
    pub client: reqwest::Client,
    /// Sends no key: for the tests that send none, or a key header of their
    /// own. A reqwest default header cannot be taken off one request.
    pub keyless: reqwest::Client,
    key: Option<TestKey>,
}

/// The key a test gateway's client sends, and who it belongs to.
pub struct TestKey {
    pub value: SecretString,
    pub team_id: Uuid,
    pub key_id: Uuid,
}

impl TestApp {
    /// A gateway with no key of its own, for the routes that need none.
    pub async fn spawn() -> Self {
        Self::spawn_without_key(test_config()).await
    }

    /// A gateway whose client sends a key. The gateway's database is
    /// migrated first, then given a team and a key with the highest limits.
    /// sqlx holds an advisory lock while it migrates, so this is safe beside
    /// the gateway's own migration.
    pub async fn spawn_with(config: Config) -> Self {
        let db = pool_for(config.database_url.expose_secret());
        sqlx::migrate!()
            .run(&db)
            .await
            .unwrap_or_else(|err| panic!("could not migrate: {err}. {START_THE_STACK}"));
        let team = unique("team");
        let team_id = keys::create_team(&db, &team)
            .await
            .expect("make the test team");
        let created = keys::create_key(&db, &team, TEST_KEY_LIMITS)
            .await
            .expect("make the test key");
        db.close().await;
        let key = TestKey {
            value: created.key,
            team_id,
            key_id: created.id,
        };
        Self::serve(config, Some(key)).await
    }

    /// A gateway with no key, whose database need not answer.
    pub async fn spawn_without_key(config: Config) -> Self {
        Self::serve(config, None).await
    }

    async fn serve(mut config: Config, key: Option<TestKey>) -> Self {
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
        let mut headers = HeaderMap::new();
        if let Some(key) = &key {
            let mut value = HeaderValue::try_from(format!("Bearer {}", key.value.expose_secret()))
                .expect("a key is a valid header value");
            // So a debug print of the client shows "Sensitive".
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        // No proxy: a proxy set in the environment must not see test traffic.
        let client = reqwest::Client::builder()
            .no_proxy()
            .default_headers(headers)
            .build()
            .expect("build the test client");
        let keyless = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build the keyless test client");
        Self {
            addr,
            client,
            keyless,
            key,
        }
    }

    /// The key the client sends.
    pub fn key(&self) -> &TestKey {
        self.key
            .as_ref()
            .expect("this test gateway was made with a key")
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

/// The head of a streamed reply, as both providers send it: chunked, no
/// length.
pub const SSE_HEAD: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream; charset=utf-8\r\ntransfer-encoding: chunked\r\n\r\n";
/// The chunk that ends a chunked body cleanly.
pub const LAST_CHUNK: &[u8] = b"0\r\n\r\n";
/// A chunk that announces 64 bytes and stops after 12: sent last, it leaves
/// the gateway inside a chunk when the connection closes.
pub const BROKEN_CHUNK: &[u8] = b"40\r\ndata: {\"id\":";

/// The messages of Gatekeeper's own error events, the same on both routes.
pub const STOPPED: &str = "the upstream provider stopped before the end of the stream";
pub const WENT_QUIET: &str = "the upstream provider went quiet mid-stream";

/// `bytes` as one chunk of a chunked body.
pub fn chunk(bytes: impl AsRef<[u8]>) -> Vec<u8> {
    let bytes = bytes.as_ref();
    let mut chunk = format!("{:x}\r\n", bytes.len()).into_bytes();
    chunk.extend_from_slice(bytes);
    chunk.extend_from_slice(b"\r\n");
    chunk
}

/// The next piece of a streamed body, within 3 s; `None` at its end.
pub async fn next_chunk(response: &mut reqwest::Response) -> Option<Bytes> {
    tokio::time::timeout(Duration::from_secs(3), response.chunk())
        .await
        .expect("the next piece of the body within 3 s")
        .expect("read the body")
}

/// Reads exactly `expected.len()` bytes of a streamed body and checks them.
pub async fn assert_next_bytes(response: &mut reqwest::Response, expected: &str) {
    let mut received = Vec::new();
    while received.len() < expected.len() {
        let piece = next_chunk(response).await.expect("more of the body");
        received.extend_from_slice(&piece);
    }
    assert_eq!(String::from_utf8_lossy(&received), expected);
}

/// The whole body, within 3 s.
pub async fn body_within_3s(response: reqwest::Response) -> Bytes {
    tokio::time::timeout(Duration::from_secs(3), response.bytes())
        .await
        .expect("the whole body within 3 s")
        .expect("read the body")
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
    /// Tell the test that every step before this one has run.
    Signal(oneshot::Sender<()>),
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
                Step::Signal(signal) => {
                    let _ = signal.send(());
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

/// Sends `head`, a request line and headers with no body, on a new
/// connection and returns the response's status code. For requests reqwest
/// cannot shape: an absolute-form request line, a repeated `Host`, or a body
/// that is announced but never sent.
pub async fn raw_status(app: &TestApp, head: &str) -> u16 {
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

/// A pool on the compose Postgres, the database the test gateways write their
/// usage rows to.
pub fn test_db() -> PgPool {
    pool_for(Config::default().database_url.expose_secret())
}

/// [`test_db`] with every migration run, for tests that use the tables
/// before any test gateway has migrated them. sqlx holds an advisory lock
/// while it migrates, so tests and gateways migrating at once are safe.
pub async fn migrated_test_db() -> PgPool {
    let db = test_db();
    sqlx::migrate!()
        .run(&db)
        .await
        .unwrap_or_else(|err| panic!("could not migrate: {err}. {START_THE_STACK}"));
    db
}

/// A new, empty database on the compose Postgres, for a test that must see
/// what happens where nothing has run yet: its name, for the test to drop it
/// when done, and its URL.
pub async fn fresh_db() -> (String, String) {
    let name = format!("gatekeeper_{}", unique("db").replace('-', "_"));
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&test_db())
        .await
        .unwrap_or_else(|err| panic!("create {name}: {err}. {START_THE_STACK}"));
    let compose_url = Config::default().database_url;
    let (server, _) = compose_url
        .expose_secret()
        .rsplit_once('/')
        .expect("a database URL ends with the database name");
    let url = format!("{server}/{name}");
    (name, url)
}

pub fn pool_for(url: &str) -> PgPool {
    PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(3))
        .connect_lazy(url)
        .expect("a valid Postgres URL")
}

/// A value no other test, and no other run, uses: a test tags its request or
/// reply with one and finds its usage row by it. Tests never delete rows from
/// the shared database.
pub fn unique(what: &str) -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is past 1970")
        .as_nanos();
    format!(
        "test-{what}-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// A `usage_events` row as the tests read it back.
#[derive(Debug, sqlx::FromRow)]
pub struct UsageRow {
    pub provider: String,
    pub model: Option<String>,
    pub response_id: Option<String>,
    pub streamed: bool,
    pub status: Option<i16>,
    pub outcome: String,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cache_read_input_tokens: Option<i64>,
    pub cache_write_input_tokens: Option<i64>,
    pub cost_micro_usd: Option<i64>,
    /// `YYYY-MM-DD`.
    pub price_date: Option<String>,
    pub latency_ms: i32,
    pub ttft_ms: Option<i32>,
    /// `NULL` only on rows from before S2.
    pub team_id: Option<Uuid>,
    pub key_id: Option<Uuid>,
}

/// Which column a test finds its row by.
#[derive(Clone, Copy, Debug)]
pub enum By {
    ResponseId,
    Model,
}

macro_rules! select_usage_where {
    ($column:literal) => {
        concat!(
            "SELECT provider, model, response_id, streamed, status, outcome, ",
            "input_tokens, output_tokens, cache_read_input_tokens, cache_write_input_tokens, ",
            "cost_micro_usd, price_date::text AS price_date, latency_ms, ttft_ms, team_id, key_id ",
            "FROM usage_events WHERE ",
            $column,
            " = $1 ORDER BY id"
        )
    };
}

/// The usage rows whose `by` column is `value`.
pub async fn usage_rows(db: &PgPool, by: By, value: &str) -> Result<Vec<UsageRow>, sqlx::Error> {
    let sql = match by {
        By::ResponseId => select_usage_where!("response_id"),
        By::Model => select_usage_where!("model"),
    };
    sqlx::query_as(sql).bind(value).fetch_all(db).await
}

/// The one usage row whose `by` column is `value`, waiting up to 5 s for the
/// writer, which works off the response path. Once a row has arrived, 300 ms
/// more show that no second row follows it.
pub async fn the_usage_row(db: &PgPool, by: By, value: &str) -> UsageRow {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match usage_rows(db, by, value).await {
            Ok(rows) if !rows.is_empty() => break,
            // Before the gateway's writer has migrated a new database, the
            // table is missing: that is "not yet", too.
            _ if tokio::time::Instant::now() >= deadline => {
                panic!("no usage row with {by:?} {value} within 5 s. {START_THE_STACK}")
            }
            _ => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut rows = usage_rows(db, by, value)
        .await
        .expect("read the usage rows");
    assert_eq!(rows.len(), 1, "one row per request: {rows:?}");
    rows.remove(0)
}

/// Sends `request` (head and body) on a new connection, waits until the
/// scripted upstream reaches its `Step::Signal`, then `wait` more, and closes
/// the connection without reading the answer: a client that leaves before
/// the reply starts. The signal, not a fixed wait, says the request went
/// upstream: the key check in front of the upstream call opens a Postgres
/// connection on a new app, which can outlast any fixed wait in a full run.
pub async fn send_and_leave(
    app: &TestApp,
    request: &[u8],
    upstream_answered: oneshot::Receiver<()>,
    wait: Duration,
) {
    let mut socket = TcpStream::connect(app.addr)
        .await
        .expect("connect to the gateway");
    socket.write_all(request).await.expect("send the request");
    tokio::time::timeout(Duration::from_secs(5), upstream_answered)
        .await
        .expect("the request reaches the upstream within 5 s")
        .expect("the upstream signals");
    tokio::time::sleep(wait).await;
}

/// Log lines kept in memory for a test to search.
#[derive(Clone, Default)]
pub struct Captured(Arc<Mutex<Vec<u8>>>);

impl Captured {
    /// Everything captured so far.
    pub fn text(&self) -> String {
        let bytes = self.0.lock().expect("no writer panicked").clone();
        String::from_utf8(bytes).expect("log lines are UTF-8")
    }
}

impl io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("no writer panicked")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Captured {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Captures this thread's log lines under the real filter at its widest, as
/// an operator could set it: `RUST_LOG=trace`. `#[tokio::test]` runs the
/// gateway's tasks on the test's own thread, so their lines land here. Hold
/// the guard until the requests are done.
///
/// Lines from crates that log through the `log` crate, as reqwest does,
/// arrive too: `LogTracer` forwards each `log` record to this thread's
/// subscriber. In production, `tracing_subscriber`'s `init()` installs it
/// (review change 1).
pub fn capture_logs() -> (Captured, DefaultGuard) {
    static LOG_TRACER: Once = Once::new();
    LOG_TRACER.call_once(|| {
        tracing_log::LogTracer::init().expect("no other logger is set in the test process");
    });
    let captured = Captured::default();
    let filter = log_filter(Some("trace"), GATEWAY_LOG_DEFAULT).expect("a valid filter");
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(captured.clone())
        .with_ansi(false)
        .finish();
    (captured, tracing::subscriber::set_default(subscriber))
}

/// A JSON POST to `path` with `body`, written out by hand for
/// [`send_and_leave`] and [`raw_status`]. It carries the gateway's test key,
/// as the client does, when the gateway has one.
pub fn raw_post(app: &TestApp, path: &str, headers: &str, body: &str) -> String {
    let authorization = app.key.as_ref().map_or_else(String::new, |key| {
        format!("authorization: Bearer {}\r\n", key.value.expose_secret())
    });
    format!(
        "POST {path} HTTP/1.1\r\nhost: {}\r\ncontent-type: application/json\r\n{authorization}{headers}content-length: {}\r\n\r\n{body}",
        app.addr,
        body.len()
    )
}
