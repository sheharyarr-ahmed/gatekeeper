//! Usage: one record per request Gatekeeper sends to a provider.
//!
//! [`Exchange`] is armed just before the request goes upstream and records
//! how the exchange ended. For now its end is one log line; the usage row
//! arrives with the `usage_events` table.

pub(crate) mod prices;

use std::time::Instant;

use axum::http::StatusCode;

use crate::error::AppError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Provider {
    OpenAi,
    Anthropic,
}

impl Provider {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
        }
    }
}

/// How an exchange with a provider ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The whole reply was passed on, whatever its status: for a stream,
    /// through its final event.
    Completed,
    /// The stream carried the provider's own error event.
    UpstreamErrorEvent,
    /// The upstream broke off, or ended without its final event; Gatekeeper
    /// sent its error event.
    StreamInterrupted,
    /// The upstream went quiet past the idle timeout mid-stream; Gatekeeper
    /// sent its error event.
    StreamTimedOut,
    /// The client left before the end; Gatekeeper closed the upstream.
    ClientDisconnected,
    /// Gatekeeper answered 502 before any reply byte.
    UpstreamUnavailable,
    /// Gatekeeper answered 504 before any reply byte.
    UpstreamTimeout,
    /// The provider refused the server's key; Gatekeeper answered 502.
    UpstreamAuthFailed,
}

impl Outcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::UpstreamErrorEvent => "upstream_error_event",
            Self::StreamInterrupted => "stream_interrupted",
            Self::StreamTimedOut => "stream_timed_out",
            Self::ClientDisconnected => "client_disconnected",
            Self::UpstreamUnavailable => "upstream_unavailable",
            Self::UpstreamTimeout => "upstream_timeout",
            Self::UpstreamAuthFailed => "upstream_auth_failed",
        }
    }

    /// How an exchange ended that Gatekeeper answered with `error` before any
    /// reply byte.
    fn of_error(error: &AppError) -> Self {
        match error {
            AppError::UpstreamTimeout => Self::UpstreamTimeout,
            AppError::UpstreamAuthFailed => Self::UpstreamAuthFailed,
            _ => Self::UpstreamUnavailable,
        }
    }
}

/// One request sent upstream, from just before `send()` to the end of the
/// reply. It is created before the request goes, so however the exchange
/// ends, its `Drop` runs: a client that leaves during the first-byte wait or
/// while a whole reply is read makes hyper drop the handler's future, and
/// this guard with it. A guard that lived only in the response stream would
/// miss those (review change 2).
pub(crate) struct Exchange {
    provider: Provider,
    /// When the request arrived, before its body was read.
    started: Instant,
    /// The status the client was sent; `None` until one is.
    status: Option<StatusCode>,
    /// `None` until someone finishes the exchange. Still `None` at `Drop`
    /// means nobody did: the client left first.
    outcome: Option<Outcome>,
}

impl Exchange {
    pub(crate) fn start(provider: Provider, started: Instant) -> Self {
        Self {
            provider,
            started,
            status: None,
            outcome: None,
        }
    }

    /// Records the status the client is about to get.
    pub(crate) fn set_status(&mut self, status: StatusCode) {
        self.status = Some(status);
    }

    pub(crate) fn finish(mut self, outcome: Outcome) {
        self.outcome = Some(outcome);
    }

    /// The exchange failed before any reply byte, with `error` as the answer.
    pub(crate) fn fail(mut self, error: &AppError) {
        self.status = Some(error.status());
        self.finish(Outcome::of_error(error));
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        let outcome = self.outcome.unwrap_or(Outcome::ClientDisconnected);
        let latency_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        tracing::info!(
            provider = self.provider.as_str(),
            status = self.status.map(|status| status.as_u16()),
            outcome = outcome.as_str(),
            latency_ms,
            "upstream exchange ended"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_before_the_reply_map_to_their_outcomes() {
        for (error, outcome) in [
            (AppError::UpstreamUnavailable, Outcome::UpstreamUnavailable),
            (AppError::UpstreamTimeout, Outcome::UpstreamTimeout),
            (AppError::UpstreamAuthFailed, Outcome::UpstreamAuthFailed),
        ] {
            assert_eq!(Outcome::of_error(&error), outcome, "{error:?}");
        }
    }
}
