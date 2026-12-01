use std::net::SocketAddr;

use tokio::net::TcpListener;

/// A gateway serving on a random local port, and a client to call it.
pub struct TestApp {
    pub addr: SocketAddr,
    pub client: reqwest::Client,
}

impl TestApp {
    pub async fn spawn() -> Self {
        // Bound before the server task starts, so requests queue on the
        // socket instead of racing the startup.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a free local port");
        let addr = listener.local_addr().expect("read the bound address");
        let app = gatekeeper::app();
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

/// Reads a response body as JSON, failing the test if it is not JSON.
pub async fn json_body(response: reqwest::Response) -> serde_json::Value {
    let bytes = response.bytes().await.expect("read the body");
    serde_json::from_slice(&bytes).expect("the body is JSON")
}
