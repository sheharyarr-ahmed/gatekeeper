use reqwest::StatusCode;

use crate::helpers::{TestApp, json_body};

#[tokio::test]
async fn unknown_route_returns_404_envelope() {
    let app = TestApp::spawn().await;

    let response = app
        .client
        .get(app.url("/no-such-route"))
        .send()
        .await
        .expect("call an unknown route");

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(response.headers()["content-type"], "application/json");
    let body = json_body(response).await;
    assert_eq!(body["error"]["type"], "not_found");
    assert!(body["error"]["message"].is_string());
}

#[tokio::test]
async fn wrong_method_returns_405_envelope() {
    let app = TestApp::spawn().await;
    // One wrong method per route: a route added below the 405 fallback in
    // the router would answer with axum's empty 405 and fail here.
    let wrong_methods = [
        (reqwest::Method::POST, "/healthz"),
        (reqwest::Method::POST, "/readyz"),
        (reqwest::Method::GET, "/openai/v1/chat/completions"),
        (reqwest::Method::GET, "/anthropic/v1/messages"),
    ];

    for (method, path) in wrong_methods {
        let response = app
            .client
            .request(method.clone(), app.url(path))
            .send()
            .await
            .expect("call a route with the wrong method");

        assert_eq!(
            response.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} {path}"
        );
        assert!(
            response.headers().contains_key("allow"),
            "{method} {path}: a 405 must say which methods are allowed"
        );
        let body = json_body(response).await;
        assert_eq!(
            body["error"]["type"], "method_not_allowed",
            "{method} {path}"
        );
    }
}
