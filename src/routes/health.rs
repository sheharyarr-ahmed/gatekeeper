//! Health endpoints for people and orchestrators.

/// Liveness: the process is up and serving HTTP. Touches nothing else.
pub(super) async fn healthz() -> &'static str {
    "ok"
}
