//! Health endpoints for people and orchestrators.

use std::{fmt::Display, sync::Arc};

use axum::extract::State;
use sqlx::PgPool;

use crate::{AppState, READY_CHECK_TIMEOUT, error::AppError};

/// Liveness: the process is up and serving HTTP. Touches nothing else.
pub(super) async fn healthz() -> &'static str {
    "ok"
}

/// Readiness: Postgres and Redis both answer within the check timeout.
/// The two checks run at the same time, so a down dependency costs one
/// timeout, not one per dependency.
pub(super) async fn readyz(State(state): State<Arc<AppState>>) -> Result<&'static str, AppError> {
    let (postgres, redis) = tokio::join!(
        check("postgres", ping_postgres(&state.db)),
        check("redis", ping_redis(&state.redis)),
    );
    let down: Vec<&'static str> = [postgres, redis].into_iter().flatten().collect();
    if down.is_empty() {
        Ok("ok")
    } else {
        Err(AppError::NotReady(down))
    }
}

/// Runs one check under the timeout. Returns the dependency's name if it
/// failed; the reason goes to the log only.
async fn check<E: Display>(
    name: &'static str,
    ping: impl Future<Output = Result<(), E>>,
) -> Option<&'static str> {
    match tokio::time::timeout(READY_CHECK_TIMEOUT, ping).await {
        Ok(Ok(())) => None,
        Ok(Err(err)) => {
            tracing::warn!(dependency = name, error = %err, "readiness check failed");
            Some(name)
        }
        Err(_) => {
            tracing::warn!(dependency = name, "readiness check timed out");
            Some(name)
        }
    }
}

async fn ping_postgres(db: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT 1").execute(db).await.map(|_| ())
}

/// A fresh connection per check: S0 keeps no Redis connection open.
async fn ping_redis(client: &redis::Client) -> redis::RedisResult<()> {
    let mut connection = client.get_multiplexed_async_connection().await?;
    redis::cmd("PING")
        .query_async::<String>(&mut connection)
        .await
        .map(|_| ())
}
