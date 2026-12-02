//! Anthropic's side of usage: what a request asks for that changes its
//! price, and reading usage from a message and from a stream's events.

use std::time::Instant;

use serde::Deserialize;

use super::{Members, RequestFacts, Surcharge, Usage, Word};
use crate::stream::Event;

/// Reads a messages body once, for the model it names and for the price
/// modifiers it asks for that the price table does not carry (A8): fast mode
/// (`"speed": "fast"`) and US-only inference (`"inference_geo": "us"`).
pub(crate) fn read_request(body: &[u8]) -> RequestFacts {
    let Some(members) = Members::parse(body) else {
        return RequestFacts::default();
    };
    let surcharge = if members.string("speed").as_deref() == Some("fast") {
        Some(Surcharge::FastMode)
    } else if members.string("inference_geo").as_deref() == Some("us") {
        Some(Surcharge::UsOnlyInference)
    } else {
        None
    };
    RequestFacts {
        model: members.model(),
        surcharge,
        readable: true,
    }
}

/// The parts of a message, whole or inside `message_start`, that usage needs.
#[derive(Deserialize)]
struct Message {
    id: Option<String>,
    model: Option<String>,
    usage: Option<Counts>,
}

/// `message_start`'s data.
#[derive(Deserialize)]
struct MessageStart {
    message: Message,
}

/// `message_delta`'s data. Its counts are cumulative (A1).
#[derive(Deserialize)]
struct MessageDelta {
    usage: Option<Counts>,
}

#[derive(Deserialize)]
struct Counts {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    /// The cache writes by lifetime.
    cache_creation: Option<CacheCreation>,
    /// Server-side tool calls, each with its own fee (A8).
    server_tool_use: Option<ServerToolUse>,
    // These three were read only through a summary of the usage object (the
    // plan's warning), so each is checked when present and ignored otherwise.
    service_tier: Option<Word>,
    speed: Option<Word>,
    inference_geo: Option<Word>,
}

#[derive(Deserialize)]
struct CacheCreation {
    ephemeral_5m_input_tokens: Option<u64>,
    ephemeral_1h_input_tokens: Option<u64>,
}

#[derive(Deserialize)]
struct ServerToolUse {
    web_search_requests: Option<u64>,
}

impl Counts {
    /// Each count reported here, and the cache split, replaces the one before
    /// it; one left out or `null` keeps its earlier value. The first
    /// surcharge reported sticks.
    fn apply(self, usage: &mut Usage) {
        usage.input_tokens = self.input_tokens.or(usage.input_tokens);
        usage.output_tokens = self.output_tokens.or(usage.output_tokens);
        usage.cache_read_input_tokens = self
            .cache_read_input_tokens
            .or(usage.cache_read_input_tokens);
        usage.cache_write_input_tokens = self
            .cache_creation_input_tokens
            .or(usage.cache_write_input_tokens);
        if let Some(split) = self.cache_creation {
            usage.cache_writes_by_lifetime = Some((
                split.ephemeral_5m_input_tokens.unwrap_or(0),
                split.ephemeral_1h_input_tokens.unwrap_or(0),
            ));
        }
        let searches = self
            .server_tool_use
            .and_then(|tools| tools.web_search_requests);
        let surcharge = if self.service_tier.is_some_and(|tier| tier.is("priority")) {
            Some(Surcharge::ServiceTier)
        } else if self.speed.is_some_and(|speed| speed.is("fast")) {
            Some(Surcharge::FastMode)
        } else if self.inference_geo.is_some_and(|geo| geo.is("us")) {
            Some(Surcharge::UsOnlyInference)
        } else if searches.is_some_and(|searches| searches > 0) {
            Some(Surcharge::WebSearch)
        } else {
            None
        };
        usage.surcharge = usage.surcharge.or(surcharge);
    }
}

impl Message {
    fn record(self, usage: &mut Usage) {
        usage.response_id = usage.response_id.take().or(self.id);
        usage.model = usage.model.take().or(self.model);
        if let Some(counts) = self.usage {
            counts.apply(usage);
        }
    }
}

/// Reads a message's id, model and token counts into `usage`.
pub(crate) fn read_reply(body: &[u8], usage: &mut Usage) -> Result<(), serde_json::Error> {
    serde_json::from_slice::<Message>(body)?.record(usage);
    Ok(())
}

/// Reads one event of a stream into `usage`: the id, model and first counts
/// from `message_start`, the cumulative counts from each `message_delta`, and
/// the first output at the first `content_block_delta`. A stream cut short
/// keeps the latest counts it reported. No other event is parsed.
pub(crate) fn read_event(event: &Event, usage: &mut Usage) -> Result<(), serde_json::Error> {
    match event.name() {
        Some(b"message_start") => {
            if let Some(data) = event.data() {
                serde_json::from_slice::<MessageStart>(&data)?
                    .message
                    .record(usage);
            }
        }
        Some(b"message_delta") => {
            if let Some(counts) = event
                .data()
                .map(|data| serde_json::from_slice::<MessageDelta>(&data))
                .transpose()?
                .and_then(|delta| delta.usage)
            {
                counts.apply(usage);
            }
        }
        Some(b"content_block_delta") => {
            usage.first_output.get_or_insert_with(Instant::now);
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::Reader;

    /// The response to A1's basic streaming request, verbatim
    /// (platform.claude.com/docs/en/build-with-claude/streaming, read
    /// 2026-12-02).
    const A1_BASIC_STREAM: &str = r#"event: message_start
data: {"type": "message_start", "message": {"id": "msg_1nZdL29xx5MUA1yADyHTEsnR8uuvGzszyY", "type": "message", "role": "assistant", "content": [], "model": "claude-opus-5-5", "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 25, "output_tokens": 1}}}

event: content_block_start
data: {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}

event: ping
data: {"type": "ping"}

event: content_block_delta
data: {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hello"}}

event: content_block_delta
data: {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "!"}}

event: content_block_stop
data: {"type": "content_block_stop", "index": 0}

event: message_delta
data: {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence":null}, "usage": {"output_tokens": 15}}

event: message_stop
data: {"type": "message_stop"}

"#;

    #[test]
    fn a1s_basic_stream_gives_the_tokens_model_and_first_output() {
        let events = Event::all_of(A1_BASIC_STREAM.as_bytes());
        assert_eq!(events.len(), 8);
        let mut reader = Reader::anthropic();
        for (i, event) in events.iter().enumerate() {
            assert!(reader.event(event), "every Anthropic event passes");
            // The clock starts at the first content_block_delta, event 3.
            assert_eq!(
                reader.usage.first_output.is_some(),
                i >= 3,
                "after event {i}"
            );
            if i == 0 {
                // A stream cut here keeps what message_start reported.
                assert_eq!(reader.usage.input_tokens, Some(25));
                assert_eq!(reader.usage.output_tokens, Some(1));
            }
        }
        let mut usage = reader.take_usage();
        assert!(usage.first_output.take().is_some());
        assert_eq!(
            usage,
            Usage {
                response_id: Some("msg_1nZdL29xx5MUA1yADyHTEsnR8uuvGzszyY".into()),
                model: Some("claude-opus-5-5".into()),
                input_tokens: Some(25),
                // message_delta's cumulative count, not message_start's 1.
                output_tokens: Some(15),
                cache_read_input_tokens: None,
                cache_write_input_tokens: None,
                first_output: None,
                standard_tier: false,
                surcharge: None,
                cache_writes_by_lifetime: None,
            }
        );
    }

    #[test]
    fn a_cumulative_message_delta_overrides_message_start() {
        let stream = concat!(
            "event: message_start\n",
            r#"data: {"type":"message_start","message":{"id":"msg_1","model":"claude-haiku-5-5","usage":{"input_tokens":10,"cache_read_input_tokens":5,"cache_creation_input_tokens":0,"output_tokens":1}}}"#,
            "\n\n",
            "event: message_delta\n",
            r#"data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":12,"cache_creation_input_tokens":3,"cache_read_input_tokens":null,"output_tokens":20}}"#,
            "\n\n",
        );
        let mut usage = Usage::default();
        for event in Event::all_of(stream.as_bytes()) {
            read_event(&event, &mut usage).expect("a readable event");
        }
        assert_eq!(usage.input_tokens, Some(12));
        assert_eq!(usage.output_tokens, Some(20));
        assert_eq!(usage.cache_write_input_tokens, Some(3));
        // null in message_delta reports nothing new.
        assert_eq!(usage.cache_read_input_tokens, Some(5));
    }

    #[test]
    fn a_whole_message_gives_the_tokens_and_model() {
        let body = concat!(
            r#"{"id":"msg_01","type":"message","role":"assistant","model":"claude-haiku-5-5","#,
            r#""content":[{"type":"text","text":"Hi"}],"stop_reason":"end_turn","stop_sequence":null,"#,
            r#""usage":{"input_tokens":20,"cache_creation_input_tokens":7,"cache_read_input_tokens":3,"output_tokens":5}}"#
        );
        let mut usage = Usage::default();
        read_reply(body.as_bytes(), &mut usage).expect("a readable message");
        assert_eq!(
            usage,
            Usage {
                response_id: Some("msg_01".into()),
                model: Some("claude-haiku-5-5".into()),
                input_tokens: Some(20),
                output_tokens: Some(5),
                cache_read_input_tokens: Some(3),
                cache_write_input_tokens: Some(7),
                first_output: None,
                standard_tier: false,
                surcharge: None,
                cache_writes_by_lifetime: None,
            }
        );
    }

    #[test]
    fn read_request_finds_the_model_and_the_surcharges_it_asks_for() {
        let facts = |body: &str| read_request(body.as_bytes());
        assert_eq!(
            facts(r#"{"model":"claude-haiku-5-5","max_tokens":32}"#),
            RequestFacts {
                model: Some("claude-haiku-5-5".into()),
                surcharge: None,
                readable: true,
            }
        );
        assert_eq!(
            facts(r#"{"model":"m","speed":"fast"}"#).surcharge,
            Some(Surcharge::FastMode)
        );
        assert_eq!(
            facts(r#"{"model":"m","inference_geo":"us"}"#).surcharge,
            Some(Surcharge::UsOnlyInference)
        );
        assert_eq!(
            facts(r#"{"model":"m","speed":"standard","inference_geo":"global"}"#).surcharge,
            None
        );
        assert_eq!(facts("\u{feff}{}"), RequestFacts::default());
    }

    #[test]
    fn the_cache_split_comes_from_cache_creation_and_the_latest_one_wins() {
        let start = concat!(
            "event: message_start\n",
            r#"data: {"type":"message_start","message":{"id":"msg_1","model":"claude-haiku-5-5","usage":{"input_tokens":10,"#,
            r#""cache_creation_input_tokens":30,"cache_read_input_tokens":5,"#,
            r#""cache_creation":{"ephemeral_5m_input_tokens":20,"ephemeral_1h_input_tokens":10},"output_tokens":1}}}"#,
            "\n\n",
            "event: message_delta\n",
            r#"data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":7}}"#,
            "\n\n",
        );
        let mut usage = Usage::default();
        for event in Event::all_of(start.as_bytes()) {
            read_event(&event, &mut usage).expect("a readable event");
        }
        assert_eq!(usage.cache_write_input_tokens, Some(30));
        assert_eq!(usage.cache_writes_by_lifetime, Some((20, 10)));
        let delta = concat!(
            "event: message_delta\n",
            r#"data: {"type":"message_delta","usage":{"cache_creation":{"ephemeral_1h_input_tokens":30}}}"#,
            "\n\n",
        );
        read_event(&Event::all_of(delta.as_bytes())[0], &mut usage).expect("a readable event");
        assert_eq!(usage.cache_writes_by_lifetime, Some((0, 30)));
    }

    #[test]
    fn surcharges_the_usage_reports_are_kept_and_the_first_sticks() {
        let surcharge = |extra: &str| {
            let body = format!(
                r#"{{"id":"msg_1","model":"m","usage":{{"input_tokens":1,"output_tokens":1{extra}}}}}"#
            );
            let mut usage = Usage::default();
            read_reply(body.as_bytes(), &mut usage).expect("a readable message");
            usage.surcharge
        };
        assert_eq!(surcharge(""), None);
        assert_eq!(surcharge(r#","service_tier":"standard""#), None);
        assert_eq!(
            surcharge(r#","service_tier":"priority""#),
            Some(Surcharge::ServiceTier)
        );
        assert_eq!(surcharge(r#","speed":"fast""#), Some(Surcharge::FastMode));
        assert_eq!(
            surcharge(r#","inference_geo":"us""#),
            Some(Surcharge::UsOnlyInference)
        );
        assert_eq!(
            surcharge(r#","server_tool_use":{"web_search_requests":0}"#),
            None
        );
        assert_eq!(
            surcharge(r#","server_tool_use":{"web_search_requests":2}"#),
            Some(Surcharge::WebSearch)
        );
        let mut usage = Usage::default();
        read_reply(
            br#"{"usage":{"input_tokens":1,"output_tokens":1,"speed":"fast"}}"#,
            &mut usage,
        )
        .expect("a readable message");
        let delta = concat!(
            "event: message_delta\n",
            r#"data: {"type":"message_delta","usage":{"output_tokens":2,"speed":"standard"}}"#,
            "\n\n",
        );
        read_event(&Event::all_of(delta.as_bytes())[0], &mut usage).expect("a readable event");
        assert_eq!(usage.surcharge, Some(Surcharge::FastMode));
    }

    #[test]
    fn a_summary_only_field_of_another_shape_keeps_the_counts() {
        let mut usage = Usage::default();
        read_reply(
            br#"{"usage":{"input_tokens":4,"output_tokens":2,"service_tier":{"tier":"priority"},"speed":7}}"#,
            &mut usage,
        )
        .expect("a readable message");
        assert_eq!(usage.surcharge, None);
        assert_eq!(
            (usage.input_tokens, usage.output_tokens),
            (Some(4), Some(2))
        );
    }
}
