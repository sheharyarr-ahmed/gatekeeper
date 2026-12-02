//! Usage: one record per request Gatekeeper sends to a provider.
//!
//! [`Exchange`] is armed just before the request goes upstream and records
//! how the exchange ended. [`Reader`] reads the reply's id, model and token
//! counts as the reply passes, in its provider's format. For now an
//! exchange's end is one log line; the usage row arrives with the
//! `usage_events` table.

pub(crate) mod anthropic;
pub(crate) mod openai;
pub(crate) mod prices;

use std::time::{Duration, Instant};

use axum::http::StatusCode;

use crate::{
    error::AppError,
    stream::{Event, Protocol},
};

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

/// What a reply says about itself: the provider's own values as it reported
/// them, `None` where it said nothing. Each token field keeps its provider's
/// meaning, so a row can be checked against the provider's usage: OpenAI's
/// prompt tokens include the cached ones, while Anthropic's input tokens are
/// only those after the last cache breakpoint.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Usage {
    /// The provider's id for the reply (`chatcmpl-…`, `msg_…`).
    pub(crate) response_id: Option<String>,
    /// The model the reply names.
    pub(crate) model: Option<String>,
    /// OpenAI `prompt_tokens`; Anthropic `input_tokens`.
    pub(crate) input_tokens: Option<u64>,
    /// OpenAI `completion_tokens`; Anthropic `output_tokens`.
    pub(crate) output_tokens: Option<u64>,
    /// OpenAI `prompt_tokens_details.cached_tokens`; Anthropic
    /// `cache_read_input_tokens`.
    pub(crate) cache_read_input_tokens: Option<u64>,
    /// OpenAI `prompt_tokens_details.cache_write_tokens`; Anthropic
    /// `cache_creation_input_tokens`.
    pub(crate) cache_write_input_tokens: Option<u64>,
    /// When the first event carrying output passed. Streams only.
    pub(crate) first_output: Option<Instant>,
}

/// Reads a reply's id, model and token counts as it passes, in its
/// provider's format, and says which stream event the client must not get.
pub(crate) struct Reader {
    provider: Provider,
    /// OpenAI only: Gatekeeper asked for usage the client did not, so the
    /// usage chunk is Gatekeeper's own. Cleared once that chunk is dropped.
    drop_usage_chunk: bool,
    usage: Usage,
    /// Usage that cannot be read is logged once per reply, not per event.
    warned: bool,
}

impl Reader {
    /// For an OpenAI reply. `drop_usage_chunk`: Gatekeeper added
    /// `include_usage` to the request, so the client never sees the chunk it
    /// brings.
    pub(crate) fn openai(drop_usage_chunk: bool) -> Self {
        Self::new(Provider::OpenAi, drop_usage_chunk)
    }

    pub(crate) fn anthropic() -> Self {
        Self::new(Provider::Anthropic, false)
    }

    fn new(provider: Provider, drop_usage_chunk: bool) -> Self {
        Self {
            provider,
            drop_usage_chunk,
            usage: Usage::default(),
            warned: false,
        }
    }

    /// How this provider's streams look.
    pub(crate) fn protocol(&self) -> Protocol {
        match self.provider {
            Provider::OpenAi => Protocol::OpenAi,
            Provider::Anthropic => Protocol::Anthropic,
        }
    }

    /// Reads a whole reply's body.
    pub(crate) fn whole(&mut self, body: &[u8]) {
        let read = match self.provider {
            Provider::OpenAi => openai::read_reply(body, &mut self.usage),
            Provider::Anthropic => anthropic::read_reply(body, &mut self.usage),
        };
        if let Err(err) = read {
            self.warn(&err);
        }
    }

    /// Reads one stream event. False for the one event the client must not
    /// get: the usage chunk Gatekeeper asked for itself. Every other event,
    /// one this cannot read included, passes.
    pub(crate) fn event(&mut self, event: &Event) -> bool {
        let usage_chunk = match self.provider {
            Provider::OpenAi => openai::read_event(event, &mut self.usage),
            Provider::Anthropic => anthropic::read_event(event, &mut self.usage).map(|()| false),
        };
        match usage_chunk {
            Ok(true) if self.drop_usage_chunk => {
                self.drop_usage_chunk = false;
                false
            }
            Ok(_) => true,
            Err(err) => {
                self.warn(&err);
                true
            }
        }
    }

    /// What has been read so far; the reader is left empty.
    pub(crate) fn take_usage(&mut self) -> Usage {
        std::mem::take(&mut self.usage)
    }

    /// Logs only the error's category and position: serde_json's message can
    /// quote the value it choked on, which came from the provider.
    fn warn(&mut self, err: &serde_json::Error) {
        if self.warned {
            return;
        }
        self.warned = true;
        tracing::warn!(
            provider = self.provider.as_str(),
            category = ?err.classify(),
            line = err.line(),
            column = err.column(),
            "could not read usage from the reply"
        );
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
    /// What the reply said about itself.
    usage: Usage,
}

impl Exchange {
    pub(crate) fn start(provider: Provider, started: Instant) -> Self {
        Self {
            provider,
            started,
            status: None,
            outcome: None,
            usage: Usage::default(),
        }
    }

    /// Records the status the client is about to get.
    pub(crate) fn set_status(&mut self, status: StatusCode) {
        self.status = Some(status);
    }

    /// Records what the reply said about itself.
    pub(crate) fn record(&mut self, usage: Usage) {
        self.usage = usage;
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
        let usage = &self.usage;
        let ttft = usage
            .first_output
            .map(|first| first.saturating_duration_since(self.started));
        tracing::info!(
            provider = self.provider.as_str(),
            status = self.status.map(|status| status.as_u16()),
            outcome = outcome.as_str(),
            latency_ms = whole_millis(self.started.elapsed()),
            ttft_ms = ttft.map(whole_millis),
            input_tokens = usage.input_tokens,
            output_tokens = usage.output_tokens,
            cache_read_input_tokens = usage.cache_read_input_tokens,
            cache_write_input_tokens = usage.cache_write_input_tokens,
            "upstream exchange ended"
        );
    }
}

/// Whole milliseconds, saturating.
fn whole_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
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
