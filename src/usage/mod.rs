//! Usage: one record per request Gatekeeper sends to a provider.
//!
//! [`Exchange`] is armed just before the request goes upstream and records
//! how the exchange ended. [`Reader`] reads the reply's id, model and token
//! counts as the reply passes, in its provider's format. When the exchange
//! ends, it logs one line and hands its record to the [`writer`], which
//! prices it and writes its `usage_events` row.

pub(crate) mod anthropic;
pub(crate) mod openai;
pub(crate) mod prices;
pub(crate) mod writer;

use std::time::{Duration, Instant};

use axum::http::StatusCode;
use serde::{
    Deserialize, Deserializer,
    de::{MapAccess, Visitor},
};
use serde_json::value::RawValue;

use self::writer::{Finished, Sink};
use crate::{
    auth::Caller,
    error::AppError,
    stream::{Event, Protocol},
};

/// The longest request `model` a row keeps. The row stores the request's
/// model when the reply names none, and model ids are short, so a longer
/// value is left out rather than stored.
const MAX_MODEL_BYTES: usize = 256;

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
    /// OpenAI only: the reply named the standard service tier, `"default"`.
    /// OpenAI's prices are that tier's, and a reply that names no tier has an
    /// unknown price (S1 answer 4).
    pub(crate) standard_tier: bool,
    /// The first thing the reply reported that the price table has no price
    /// for.
    pub(crate) surcharge: Option<Surcharge>,
    /// Anthropic only: the cache writes by lifetime, 5 minutes then 1 hour
    /// (`cache_creation`), when the reply splits them.
    pub(crate) cache_writes_by_lifetime: Option<(u64, u64)>,
}

/// Something that changes a request's price which the price table does not
/// carry, so the request's cost stays unknown (S1 answer 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Surcharge {
    /// A service tier other than the standard one: OpenAI flex, scale,
    /// priority or fast; Anthropic priority.
    ServiceTier,
    /// Anthropic fast mode.
    FastMode,
    /// Anthropic US-only inference, 1.1 times the price (A8).
    UsOnlyInference,
    /// A per-call tool fee: Anthropic web search (A8).
    WebSearch,
}

impl Surcharge {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ServiceTier => "service_tier",
            Self::FastMode => "fast_mode",
            Self::UsOnlyInference => "us_only_inference",
            Self::WebSearch => "web_search",
        }
    }
}

/// What the request itself says that its row needs, read before the request
/// goes upstream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RequestFacts {
    /// The request's `model`: the row's model when the reply names none, and
    /// the price lookup's second try.
    pub(crate) model: Option<String>,
    /// A surcharge the request asks for.
    pub(crate) surcharge: Option<Surcharge>,
    /// Gatekeeper could read the body. When it could not, the surcharges it
    /// asks for are unknown, and so is an Anthropic request's price.
    pub(crate) readable: bool,
}

/// A JSON object's members in order, repeated names kept, each value the
/// raw text the client sent. serde_json checks the whole object while
/// reading it, but copies no value.
struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'a> Members<'a> {
    /// `None` unless `json` is one JSON object serde_json can read.
    fn parse(json: &'a [u8]) -> Option<Self> {
        serde_json::from_slice(json).ok()
    }

    /// The value of the last member called `name`: with a repeated name the
    /// last one wins, as in Python's and Go's JSON parsers.
    fn last(&self, name: &str) -> Option<&'a RawValue> {
        self.0
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| *value)
    }

    /// The last member called `name`, when it is a JSON string, unescaped.
    fn string(&self, name: &str) -> Option<String> {
        self.last(name)
            .and_then(|value| serde_json::from_str(value.get()).ok())
    }

    /// The request's `model`, when it is a string no longer than a row keeps.
    fn model(&self) -> Option<String> {
        self.string("model")
            .filter(|model| model.len() <= MAX_MODEL_BYTES)
    }
}

impl<'de> Deserialize<'de> for Members<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MembersVisitor;

        impl<'de> Visitor<'de> for MembersVisitor {
            type Value = Members<'de>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut members = Vec::new();
                while let Some(member) = map.next_entry()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }

        deserializer.deserialize_map(MembersVisitor)
    }
}

/// A reply field read only to compare with a known word (a service tier, a
/// speed). Any value that is not a string counts as no word, so a field of an
/// unexpected shape never costs the reply its token counts.
struct Word(Option<String>);

impl Word {
    fn is(&self, word: &str) -> bool {
        self.0.as_deref() == Some(word)
    }
}

impl<'de> Deserialize<'de> for Word {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self(match serde_json::Value::deserialize(deserializer)? {
            serde_json::Value::String(word) => Some(word),
            _ => None,
        }))
    }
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
    /// Whose key the request carried: its team and key go in the row and
    /// the log line.
    caller: Caller,
    /// What the request said that the row needs.
    request: RequestFacts,
    /// The upstream answered with an event stream.
    streamed: bool,
    /// The status the client was sent; `None` until one is.
    status: Option<StatusCode>,
    /// `None` until someone finishes the exchange. Still `None` at `Drop`
    /// means nobody did: the client left first.
    outcome: Option<Outcome>,
    /// What the reply said about itself.
    usage: Usage,
    /// Where the finished exchange's record goes.
    sink: Sink,
}

impl Exchange {
    pub(crate) fn start(
        provider: Provider,
        started: Instant,
        caller: Caller,
        request: RequestFacts,
        sink: Sink,
    ) -> Self {
        Self {
            provider,
            started,
            caller,
            request,
            streamed: false,
            status: None,
            outcome: None,
            usage: Usage::default(),
            sink,
        }
    }

    /// Records that the upstream answered with an event stream.
    pub(crate) fn set_streamed(&mut self) {
        self.streamed = true;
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

/// Logs how the exchange ended and hands its record to the writer, which
/// never makes this wait.
impl Drop for Exchange {
    fn drop(&mut self) {
        let outcome = self.outcome.unwrap_or(Outcome::ClientDisconnected);
        let status = self.status.map(|status| status.as_u16());
        let usage = std::mem::take(&mut self.usage);
        let latency = self.started.elapsed();
        let ttft = usage
            .first_output
            .map(|first| first.saturating_duration_since(self.started));
        tracing::info!(
            provider = self.provider.as_str(),
            team_id = %self.caller.team_id,
            key_id = %self.caller.key_id,
            status,
            outcome = outcome.as_str(),
            latency_ms = whole_millis(latency),
            ttft_ms = ttft.map(whole_millis),
            input_tokens = usage.input_tokens,
            output_tokens = usage.output_tokens,
            cache_read_input_tokens = usage.cache_read_input_tokens,
            cache_write_input_tokens = usage.cache_write_input_tokens,
            "upstream exchange ended"
        );
        self.sink.send(Finished {
            provider: self.provider,
            caller: self.caller,
            streamed: self.streamed,
            status,
            outcome,
            usage,
            request: std::mem::take(&mut self.request),
            latency,
            ttft,
        });
    }
}

/// Whole milliseconds, saturating.
fn whole_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{auth::TEST_CALLER, usage::writer::test_sink};

    #[test]
    fn an_exchange_nobody_finished_is_recorded_as_a_client_that_left() {
        let (sink, mut finished) = test_sink();
        let request = RequestFacts {
            model: Some("test-gpt".into()),
            surcharge: None,
            readable: true,
        };
        let mut exchange = Exchange::start(
            Provider::OpenAi,
            Instant::now(),
            TEST_CALLER,
            request.clone(),
            sink,
        );
        exchange.set_streamed();
        drop(exchange);
        let record = finished.try_recv().expect("one record");
        assert_eq!(record.outcome, Outcome::ClientDisconnected);
        assert_eq!(record.status, None);
        assert!(record.streamed);
        assert_eq!(record.request, request);
        assert_eq!(
            record.caller, TEST_CALLER,
            "the caller travels with the record"
        );
        assert!(finished.try_recv().is_err(), "only one record");
    }

    #[test]
    fn a_failed_exchange_is_recorded_with_the_status_the_client_got() {
        let (sink, mut finished) = test_sink();
        let exchange = Exchange::start(
            Provider::Anthropic,
            Instant::now(),
            TEST_CALLER,
            RequestFacts::default(),
            sink,
        );
        exchange.fail(&AppError::UpstreamTimeout);
        let record = finished.try_recv().expect("one record");
        assert_eq!(record.provider, Provider::Anthropic);
        assert_eq!(record.outcome, Outcome::UpstreamTimeout);
        assert_eq!(record.status, Some(504));
        assert!(!record.streamed);
        assert!(finished.try_recv().is_err(), "only one record");
    }

    #[test]
    fn the_request_model_is_kept_only_when_it_is_a_short_string() {
        let model = |body: &str| Members::parse(body.as_bytes()).and_then(|m| m.model());
        assert_eq!(
            model(r#"{"model":"gpt-6-luna"}"#).as_deref(),
            Some("gpt-6-luna")
        );
        assert_eq!(model(r#"{"model":"a","model":"b"}"#).as_deref(), Some("b"));
        assert_eq!(model(r#"{"model":"caf\u00e9"}"#).as_deref(), Some("café"));
        assert_eq!(model(r#"{"model":7}"#), None);
        assert_eq!(model(r#"{"messages":[]}"#), None);
        let longest = "m".repeat(MAX_MODEL_BYTES);
        assert_eq!(
            model(&format!(r#"{{"model":"{longest}"}}"#)),
            Some(longest.clone())
        );
        assert_eq!(model(&format!(r#"{{"model":"{longest}m"}}"#)), None);
    }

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
