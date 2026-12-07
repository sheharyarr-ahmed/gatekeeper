//! The rate limit: a token bucket per key, kept in Redis the GCRA way as one
//! timestamp, and checked and moved on by one Lua script (PLAN items 7 to
//! 10).
//!
//! GCRA keeps TAT: the time the key's next request would be due if it sent
//! at exactly its rate. With `interval = 60 s / per_minute` and `tolerance =
//! interval × (burst − 1)`, a request at `now` passes if `now ≥ TAT −
//! tolerance`, and TAT then moves on by one interval. That is a token bucket
//! of size `burst`, refilled at `per_minute`, in one integer.
//!
//! Redis runs a script atomically, so two requests never read the same TAT,
//! and the clock is Redis's own `TIME`, which every gateway shares. Redis
//! down, a Redis error, or no answer within 2 s gives 503: the limit fails
//! closed.

use std::time::Duration;

use anyhow::Context;
use redis::{
    Client, Script,
    aio::{ConnectionManager, ConnectionManagerConfig},
};

use crate::{auth::Caller, error::AppError};

/// How long a check may take in all, connecting included: the bound
/// `/readyz` uses. The redis crate's own 500 ms response timeout and 1 s
/// connect timeout apply inside it.
const LIMIT_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// A minute in microseconds, the script's unit.
const MINUTE_US: u64 = 60_000_000;

/// The highest per-minute limit: one request a microsecond.
pub(crate) const MAX_PER_MINUTE: u32 = 60_000_000;

/// The highest burst.
pub(crate) const MAX_BURST: u32 = 1_000_000;

/// Reads TAT, decides, and writes the next TAT, in one EVALSHA. KEYS[1]: the
/// key's bucket. ARGV[1]: microseconds per request. ARGV[2]: how far TAT may
/// run ahead of now. Returns {1, 0} to admit, or {0, microseconds until a
/// request would pass}. Each write expires when the bucket is full again,
/// so an idle bucket leaves Redis on its own.
const SCRIPT: &str = r"
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000000 + tonumber(time[2])
local interval = tonumber(ARGV[1])
local tolerance = tonumber(ARGV[2])
local tat = tonumber(redis.call('GET', KEYS[1])) or now
if tat < now then tat = now end
local allowed_at = tat - tolerance
if now < allowed_at then
  return {0, allowed_at - now}
end
local next_tat = tat + interval
redis.call('SET', KEYS[1], next_tat, 'PX', math.ceil((next_tat - now) / 1000))
return {1, 0}
";

/// A key's limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Limit {
    /// Requests a minute, 1 to [`MAX_PER_MINUTE`].
    pub(crate) per_minute: u32,
    /// Requests that can go at once, 1 to [`MAX_BURST`].
    pub(crate) burst: u32,
}

impl Limit {
    /// The time between two requests at exactly the limit, in microseconds,
    /// rounded up so a key never gets more than its limit. Settings and the
    /// database both keep the values in range; the clamp only keeps a bad
    /// one from dividing by zero.
    fn interval_us(self) -> u64 {
        MINUTE_US.div_ceil(u64::from(self.per_minute.clamp(1, MAX_PER_MINUTE)))
    }

    /// How far TAT may run ahead of now: one interval for each request of
    /// the burst after the first.
    fn tolerance_us(self) -> u64 {
        self.interval_us() * u64::from(self.burst.clamp(1, MAX_BURST) - 1)
    }
}

/// The caller's own limits where its key has them, the default otherwise.
fn limit_for(caller: &Caller, default: Limit) -> Limit {
    let own = |value: Option<i32>, default: u32| {
        value
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or(default)
    };
    Limit {
        per_minute: own(caller.per_minute, default.per_minute),
        burst: own(caller.burst, default.burst),
    }
}

/// The 429's `Retry-After`, in whole seconds: rounded up, so a client that
/// waits that long passes, and at least 1.
fn retry_after_secs(wait_us: i64) -> u64 {
    u64::try_from(wait_us)
        .unwrap_or(0)
        .div_ceil(1_000_000)
        .max(1)
}

/// The script, the Redis connection, and the default limit.
pub(crate) struct Limiter {
    /// One multiplexed connection that reconnects on its own; clones share
    /// it.
    redis: ConnectionManager,
    script: Script,
    /// Put in front of every bucket's name (`GATEKEEPER_REDIS_PREFIX`).
    prefix: String,
    /// For a key without limits of its own.
    default: Limit,
}

impl Limiter {
    /// Makes the limiter without connecting: the connection opens on the
    /// first check, so the gateway starts while Redis is down (S0).
    pub(crate) fn new(client: Client, prefix: String, default: Limit) -> anyhow::Result<Self> {
        let redis = ConnectionManager::new_lazy_with_config(client, ConnectionManagerConfig::new())
            .context("could not set up the Redis connection for rate limits")?;
        Ok(Self {
            redis,
            script: Script::new(SCRIPT),
            prefix,
            default,
        })
    }

    /// Takes one request from the caller's bucket. `Ok` lets the request go
    /// on; an empty bucket gives 429 with the wait, and Redis down, failing
    /// or slower than 2 s gives 503.
    pub(crate) async fn check(&self, caller: &Caller) -> Result<(), AppError> {
        let limit = limit_for(caller, self.default);
        // The key's id, never its hash: Redis key names show up in MONITOR,
        // SLOWLOG and KEYS output.
        let bucket = format!("{}ratelimit:{}", self.prefix, caller.key_id);
        let mut invocation = self.script.key(bucket);
        invocation
            .arg(limit.interval_us())
            .arg(limit.tolerance_us());
        let mut redis = self.redis.clone();
        let call = invocation.invoke_async::<(i64, i64)>(&mut redis);
        match tokio::time::timeout(LIMIT_CHECK_TIMEOUT, call).await {
            Ok(Ok((1, _))) => Ok(()),
            Ok(Ok((_, wait_us))) => {
                let retry_after_secs = retry_after_secs(wait_us);
                tracing::info!(
                    reason = "over_limit",
                    key_id = %caller.key_id,
                    retry_after_secs,
                    "request over its key's rate limit"
                );
                Err(AppError::RateLimited { retry_after_secs })
            }
            Ok(Err(err)) => {
                // The kind only: a server error's message can quote a value.
                tracing::warn!(kind = ?err.kind(), "the rate limit check failed");
                Err(AppError::RateLimitUnavailable)
            }
            Err(_) => {
                tracing::warn!(kind = "timed_out", "the rate limit check failed");
                Err(AppError::RateLimitUnavailable)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::Arc,
        time::{SystemTime, UNIX_EPOCH},
    };

    use secrecy::ExposeSecret;
    use tokio::{sync::Barrier, task::JoinSet};

    use super::*;
    use crate::{auth::TEST_CALLER, config::Config};

    #[test]
    fn retry_after_rounds_up_to_whole_seconds() {
        for (wait_us, expected) in [(1, 1), (1_000_000, 1), (1_000_001, 2), (0, 1)] {
            assert_eq!(retry_after_secs(wait_us), expected, "{wait_us} µs");
        }
    }

    #[test]
    fn the_interval_rounds_up_so_a_key_never_beats_its_limit() {
        let interval = |per_minute| {
            Limit {
                per_minute,
                burst: 1,
            }
            .interval_us()
        };
        assert_eq!(interval(1), 60_000_000);
        assert_eq!(interval(60), 1_000_000);
        // 60 s / 7 is 8,571,428.57 µs.
        assert_eq!(interval(7), 8_571_429);
        assert_eq!(interval(MAX_PER_MINUTE), 1);
        let tolerance = |burst| {
            Limit {
                per_minute: 60,
                burst,
            }
            .tolerance_us()
        };
        assert_eq!(tolerance(1), 0);
        assert_eq!(tolerance(10), 9_000_000);
    }

    #[test]
    fn a_key_without_its_own_limits_takes_the_default() {
        let default = Limit {
            per_minute: 60,
            burst: 10,
        };
        assert_eq!(limit_for(&TEST_CALLER, default), default);
        let own = Caller {
            per_minute: Some(600),
            burst: Some(20),
            ..TEST_CALLER
        };
        assert_eq!(
            limit_for(&own, default),
            Limit {
                per_minute: 600,
                burst: 20
            }
        );
        let half = Caller {
            burst: Some(3),
            ..TEST_CALLER
        };
        assert_eq!(
            limit_for(&half, default),
            Limit {
                per_minute: 60,
                burst: 3
            }
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn the_limiter_admits_exactly_the_burst_under_concurrency() {
        // Against the compose Redis, under a prefix no other test uses.
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is past 1970")
            .as_nanos();
        let client =
            Client::open(Config::default().redis_url.expose_secret()).expect("a valid Redis URL");
        let prefix = format!("gatekeeper-test-{}-{nanos}:", std::process::id());
        // A minute between tokens: only a burst that took a minute could
        // admit an eleventh.
        let default = Limit {
            per_minute: 1,
            burst: 10,
        };
        let limiter =
            Arc::new(Limiter::new(client.clone(), prefix.clone(), default).expect("a limiter"));
        let start = Arc::new(Barrier::new(200));
        let mut checks = JoinSet::new();
        for _ in 0..200 {
            let (limiter, start) = (Arc::clone(&limiter), Arc::clone(&start));
            checks.spawn(async move {
                start.wait().await;
                limiter.check(&TEST_CALLER).await
            });
        }
        let mut admitted = 0;
        while let Some(result) = checks.join_next().await {
            match result.expect("a check task") {
                Ok(()) => admitted += 1,
                Err(AppError::RateLimited { .. }) => {}
                Err(other) => panic!(
                    "the check failed: {other}. Is the local stack up? Start it with: docker compose -f deploy/docker-compose.yml up -d --wait"
                ),
            }
        }

        assert_eq!(admitted, 10);
        let mut redis = client
            .get_multiplexed_async_connection()
            .await
            .expect("connect to Redis");
        let _: i64 = redis::cmd("DEL")
            .arg(format!("{prefix}ratelimit:{}", TEST_CALLER.key_id))
            .query_async(&mut redis)
            .await
            .expect("delete the bucket");
    }
}
