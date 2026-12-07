use reqwest::StatusCode;

use crate::helpers::{START_THE_STACK, TestApp, closed_port, json_body, test_config};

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

#[tokio::test]
async fn readyz_returns_ok_when_postgres_and_redis_answer() {
    let app = TestApp::spawn().await;

    let response = app
        .client
        .get(app.url("/readyz"))
        .send()
        .await
        .expect("call /readyz");

    let status = response.status();
    let body = response.text().await.expect("read the body");
    assert_eq!(
        status,
        StatusCode::OK,
        "/readyz answered {status}: {body}\n{START_THE_STACK}"
    );
    assert_eq!(body, "ok");
}

#[tokio::test]
async fn readyz_returns_503_naming_the_dependency_that_is_down() {
    let mut config = test_config();
    config.redis_url = format!("redis://127.0.0.1:{}", closed_port().await).into();
    let app = TestApp::spawn_with(config).await;

    let response = app
        .client
        .get(app.url("/readyz"))
        .send()
        .await
        .expect("call /readyz");

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = json_body(response).await;
    assert_eq!(body["error"]["type"], "not_ready");
    let message = body["error"]["message"].as_str().expect("a message");
    assert!(message.contains("redis"), "{message}");
    assert!(
        !message.contains("postgres"),
        "{message}: Postgres should be up and must not be named.\n{START_THE_STACK}"
    );
}

#[tokio::test]
async fn healthz_stays_ok_when_dependencies_are_down() {
    let mut config = test_config();
    config.database_url = format!(
        "postgres://gatekeeper:gatekeeper@127.0.0.1:{}/gatekeeper",
        closed_port().await
    )
    .into();
    config.redis_url = format!("redis://127.0.0.1:{}", closed_port().await).into();
    // Its Postgres is a closed port, so the gateway can have no key.
    let app = TestApp::spawn_without_key(config).await;

    let response = app
        .client
        .get(app.url("/healthz"))
        .send()
        .await
        .expect("call /healthz");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.expect("read the body"), "ok");
}
