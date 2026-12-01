use reqwest::StatusCode;

use crate::helpers::TestApp;

#[tokio::test]
async fn healthz_returns_ok() {
    let app = TestApp::spawn().await;

    let response = app
        .client
        .get(app.url("/healthz"))
        .send()
        .await
        .expect("call /healthz");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.expect("read the body"), "ok");
}
