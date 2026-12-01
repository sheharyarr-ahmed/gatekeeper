use std::net::SocketAddr;

use gatekeeper::config::Config;
use tokio::net::TcpListener;

/// Appended to assertions that need the local stack, so a red test says how
/// to fix it instead of skipping (S0 plan, answer 4).
pub const START_THE_STACK: &str = "Is the local stack up? Start it with: docker compose -f deploy/docker-compose.yml up -d --wait";

/// Settings for a test gateway: the defaults, which point at the compose stack.
pub fn test_config() -> Config {
    Config::default()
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

    pub async fn spawn_with(config: Config) -> Self {
        let app = gatekeeper::app(config).expect("the test settings build a gateway");
        // Bound before the server task starts, so requests queue on the
        // socket instead of racing the startup.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a free local port");
        let addr = listener.local_addr().expect("read the bound address");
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
