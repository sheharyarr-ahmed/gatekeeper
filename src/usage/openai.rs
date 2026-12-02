//! OpenAI's side of usage: asking a stream for its usage, and reading usage
//! from a chat completion and from a stream's chunks.

use std::time::Instant;

use axum::body::Bytes;
use serde::{
    Deserialize, Deserializer,
    de::{IgnoredAny, MapAccess, Visitor},
};
use serde_json::value::RawValue;

use super::Usage;
use crate::stream::Event;

/// The body to send upstream when Gatekeeper must change it (S1 answer 3): a
/// request for a stream that does not ask for usage gets
/// `stream_options.include_usage` set to `true`, so the stream ends with a
/// usage chunk. `None` sends the body as it came: it asks for no stream, or
/// for usage already, or this cannot read it or its `stream_options`, which
/// leaves it for the provider to judge.
///
/// Only the top-level object is written again, and `stream_options` goes
/// last. Every other member's value is copied as the client wrote it, never
/// re-encoded, so numbers, strings and escapes reach OpenAI unchanged; only
/// the whitespace between top-level members is dropped.
pub(crate) fn ask_for_usage(body: &[u8]) -> Option<Bytes> {
    let members = Members::parse(body)?;
    if !members.asks_for_stream() {
        return None;
    }
    let mut options = Vec::new();
    if let Some(sent) = members
        .last("stream_options")
        .filter(|value| value.get() != "null")
    {
        let sent = Members::parse(sent.get().as_bytes())?;
        match sent.last("include_usage").map(RawValue::get) {
            Some("true") => return None,
            None | Some("false" | "null") => {}
            // Not a boolean: OpenAI refuses it, so it goes as sent.
            Some(_) => return None,
        }
        options.extend(
            sent.0
                .into_iter()
                .filter(|(name, _)| name != "include_usage"),
        );
    }
    let options = write_object(
        64,
        options
            .iter()
            .map(|(name, value)| (name.as_str(), value.get()))
            .chain([("include_usage", "true")]),
    )?;
    let options = std::str::from_utf8(&options).ok()?;
    let body = write_object(
        body.len() + options.len() + 20,
        members
            .0
            .iter()
            .filter(|(name, _)| name != "stream_options")
            .map(|(name, value)| (name.as_str(), value.get()))
            .chain([("stream_options", options)]),
    )?;
    Some(Bytes::from(body))
}

/// `{"name":value,…}` from names and raw JSON values, with no whitespace.
fn write_object<'a>(
    capacity: usize,
    members: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<Vec<u8>> {
    let mut object = Vec::with_capacity(capacity);
    object.push(b'{');
    for (i, (name, value)) in members.into_iter().enumerate() {
        if i > 0 {
            object.push(b',');
        }
        serde_json::to_writer(&mut object, name).ok()?;
        object.push(b':');
        object.extend_from_slice(value.as_bytes());
    }
    object.push(b'}');
    Some(object)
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

    /// The top-level `stream` is `true`. Anything else (no `stream`, `false`,
    /// `"true"`) is for the provider to judge. Whether a reply is streamed
    /// follows the reply's content-type, not this flag, so a body serde_json
    /// cannot read but the provider can (with a leading byte order mark, say)
    /// still streams.
    fn asks_for_stream(&self) -> bool {
        // JSON writes `true` one way only.
        self.last("stream")
            .is_some_and(|value| value.get() == "true")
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

/// The parts of a chat completion, or of one chunk of a streamed one, that
/// usage needs. serde skips everything else without keeping it.
#[derive(Deserialize)]
struct Completion<'a> {
    id: Option<String>,
    model: Option<String>,
    /// `null` on every chunk but the usage chunk.
    usage: Option<Counts>,
    #[serde(borrow)]
    choices: Option<Vec<Choice<'a>>>,
}

#[derive(Deserialize)]
struct Choice<'a> {
    /// A chunk's choice has a delta; a whole completion's has a message.
    #[serde(borrow)]
    delta: Option<Delta<'a>>,
}

/// What one chunk adds to the reply.
#[derive(Deserialize)]
struct Delta<'a> {
    /// Kept raw, so the text is never copied: `""` is the one empty string.
    #[serde(borrow)]
    content: Option<&'a RawValue>,
    #[serde(borrow)]
    refusal: Option<&'a RawValue>,
    tool_calls: Option<Vec<IgnoredAny>>,
    function_call: Option<IgnoredAny>,
    audio: Option<IgnoredAny>,
}

impl Delta<'_> {
    /// The chunk carries output: text, a refusal, a tool call, a function
    /// call or audio. The first chunk's empty content is not output.
    fn has_output(&self) -> bool {
        let text = |value: Option<&RawValue>| value.is_some_and(|value| value.get() != r#""""#);
        text(self.content)
            || text(self.refusal)
            || self
                .tool_calls
                .as_ref()
                .is_some_and(|calls| !calls.is_empty())
            || self.function_call.is_some()
            || self.audio.is_some()
    }
}

#[derive(Deserialize)]
struct Counts {
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    prompt_tokens_details: Option<PromptDetails>,
}

#[derive(Deserialize)]
struct PromptDetails {
    cached_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
}

impl Completion<'_> {
    /// The first id and model seen are kept; usage counts are taken whole.
    fn record(self, usage: &mut Usage) {
        usage.response_id = usage.response_id.take().or(self.id);
        usage.model = usage.model.take().or(self.model);
        if let Some(counts) = self.usage {
            let details = counts.prompt_tokens_details;
            usage.input_tokens = counts.prompt_tokens;
            usage.output_tokens = counts.completion_tokens;
            usage.cache_read_input_tokens = details.as_ref().and_then(|d| d.cached_tokens);
            usage.cache_write_input_tokens = details.and_then(|d| d.cache_write_tokens);
        }
    }
}

/// Reads a chat completion's id, model and token counts into `usage`.
pub(crate) fn read_reply(body: &[u8], usage: &mut Usage) -> Result<(), serde_json::Error> {
    serde_json::from_slice::<Completion<'_>>(body)?.record(usage);
    Ok(())
}

/// Reads one event of a stream into `usage`. `Ok(true)` for the usage chunk:
/// its `usage` is an object and its `choices` is empty (O1).
pub(crate) fn read_event(event: &Event, usage: &mut Usage) -> Result<bool, serde_json::Error> {
    let Some(data) = event.data() else {
        return Ok(false);
    };
    if data.starts_with(b"[DONE]") {
        return Ok(false);
    }
    let chunk: Completion<'_> = serde_json::from_slice(&data)?;
    let usage_chunk = chunk.usage.is_some() && chunk.choices.as_ref().is_some_and(Vec::is_empty);
    let output = chunk
        .choices
        .iter()
        .flatten()
        .filter_map(|choice| choice.delta.as_ref())
        .any(Delta::has_output);
    if output {
        usage.first_output.get_or_insert_with(Instant::now);
    }
    chunk.record(usage);
    Ok(usage_chunk)
}

/// S0's check, kept so its tests run unchanged, now against the parser the
/// edit uses.
#[cfg(test)]
fn asks_for_stream(body: &[u8]) -> bool {
    Members::parse(body).is_some_and(|members| members.asks_for_stream())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::Reader;

    fn edited(body: &str) -> Option<String> {
        ask_for_usage(body.as_bytes())
            .map(|body| String::from_utf8(body.to_vec()).expect("the edited body is UTF-8"))
    }

    #[test]
    fn only_a_true_stream_flag_counts_as_streaming() {
        assert!(asks_for_stream(br#"{"model":"m","stream":true}"#));
        for body in [
            r#"{"model":"m"}"#,
            r#"{"model":"m","stream":false}"#,
            r#"{"model":"m","stream":"true"}"#,
            r#"[{"stream":true}]"#,
            "not json",
            "",
        ] {
            assert!(!asks_for_stream(body.as_bytes()), "{body:?}");
        }
    }

    #[test]
    fn a_repeated_stream_key_follows_the_last_one() {
        assert!(asks_for_stream(br#"{"stream":false,"stream":true}"#));
        assert!(!asks_for_stream(br#"{"stream":true,"stream":false}"#));
    }

    #[test]
    fn include_usage_is_added_when_stream_options_is_missing_or_null() {
        let expected = r#"{"model":"m","stream":true,"stream_options":{"include_usage":true}}"#;
        assert_eq!(
            edited(r#"{"model":"m","stream":true}"#).as_deref(),
            Some(expected)
        );
        assert_eq!(
            edited(r#"{"model":"m","stream_options":null,"stream":true}"#).as_deref(),
            Some(expected)
        );
    }

    #[test]
    fn include_usage_is_merged_into_stream_options_keeping_its_other_members() {
        assert_eq!(
            edited(r#"{"stream":true,"stream_options":{"include_obfuscation":false}}"#).as_deref(),
            Some(
                r#"{"stream":true,"stream_options":{"include_obfuscation":false,"include_usage":true}}"#
            )
        );
    }

    #[test]
    fn include_usage_false_or_null_is_overridden() {
        for sent in ["false", "null"] {
            assert_eq!(
                edited(&format!(
                    r#"{{"stream":true,"stream_options":{{"include_usage":{sent},"include_obfuscation":true}}}}"#
                ))
                .as_deref(),
                Some(r#"{"stream":true,"stream_options":{"include_obfuscation":true,"include_usage":true}}"#),
                "{sent}"
            );
        }
    }

    #[test]
    fn bodies_that_ask_for_usage_or_no_stream_are_untouched() {
        for body in [
            // Usage asked for already.
            r#"{"stream":true,"stream_options":{"include_usage":true}}"#,
            r#"{"stream":true,"stream_options":{"include_usage":false,"include_usage":true}}"#,
            // No stream.
            r#"{"model":"m"}"#,
            r#"{"stream":false,"stream_options":null}"#,
            r#"{"stream":"true"}"#,
            // Shapes for the provider to judge.
            r#"{"stream":true,"stream_options":5}"#,
            r#"{"stream":true,"stream_options":[]}"#,
            r#"{"stream":true,"stream_options":{"include_usage":"yes"}}"#,
            "\u{feff}{\"stream\":true}",
            r#"[{"stream":true}]"#,
            r#"{"stream":true} trailing"#,
            "not json",
        ] {
            assert_eq!(edited(body), None, "{body:?}");
        }
    }

    #[test]
    fn other_members_are_copied_byte_for_byte() {
        let body = concat!(
            r#"{"model":"m", "temperature":1e2,"top_p":0.1000000000000000055511151231257827,"#,
            r#""messages":[{"role":"user","content":"café é \"q\" \ud83d"}],"#,
            r#""metadata":{"nested":{"a":[1, 2.50, -0]}},"stream":true}"#
        );
        let expected = concat!(
            r#"{"model":"m","temperature":1e2,"top_p":0.1000000000000000055511151231257827,"#,
            r#""messages":[{"role":"user","content":"café é \"q\" \ud83d"}],"#,
            r#""metadata":{"nested":{"a":[1, 2.50, -0]}},"stream":true,"#,
            r#""stream_options":{"include_usage":true}}"#
        );
        assert_eq!(edited(body).as_deref(), Some(expected));
    }

    #[test]
    fn the_last_duplicate_key_wins() {
        // The last `stream` decides, and both copies go as sent.
        assert_eq!(
            edited(r#"{"stream":false,"stream":true}"#).as_deref(),
            Some(r#"{"stream":false,"stream":true,"stream_options":{"include_usage":true}}"#)
        );
        assert_eq!(edited(r#"{"stream":true,"stream":false}"#), None);
        // The last `stream_options` decides; one edited copy replaces them all.
        assert_eq!(
            edited(
                r#"{"stream":true,"stream_options":{"include_usage":true},"stream_options":null}"#
            )
            .as_deref(),
            Some(r#"{"stream":true,"stream_options":{"include_usage":true}}"#)
        );
        assert_eq!(
            edited(
                r#"{"stream":true,"stream_options":null,"stream_options":{"include_usage":true}}"#
            ),
            None
        );
    }

    /// A stream in the shape O1 documents: its example's three chunks, with
    /// `"usage":null` as O1 says chunks carry when usage is asked for, then
    /// the usage chunk its text describes (no example of that one is printed).
    const O1_STREAM: &str = concat!(
        r#"data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1694268190,"model":"gpt-6.2-astra","system_fingerprint":"fp_44709d6fcb","choices":[{"index":0,"delta":{"role":"assistant","content":""},"logprobs":null,"finish_reason":null}],"usage":null}"#,
        "\n\n",
        r#"data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1694268190,"model":"gpt-6.2-astra","system_fingerprint":"fp_44709d6fcb","choices":[{"index":0,"delta":{"content":"Hello"},"logprobs":null,"finish_reason":null}],"usage":null}"#,
        "\n\n",
        r#"data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1694268190,"model":"gpt-6.2-astra","system_fingerprint":"fp_44709d6fcb","choices":[{"index":0,"delta":{},"logprobs":null,"finish_reason":"stop"}],"usage":null}"#,
        "\n\n",
        r#"data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1694268190,"model":"gpt-6.2-astra","system_fingerprint":"fp_44709d6fcb","choices":[],"usage":{"prompt_tokens":9,"completion_tokens":12,"total_tokens":21,"prompt_tokens_details":{"cached_tokens":4,"cache_write_tokens":2,"audio_tokens":0},"completion_tokens_details":{"reasoning_tokens":0}}}"#,
        "\n\n",
        "data: [DONE]\n\n",
    );

    #[test]
    fn chunks_in_o1s_shape_give_the_tokens_model_and_first_output() {
        for drop_usage_chunk in [true, false] {
            let mut reader = Reader::openai(drop_usage_chunk);
            let mut passed = Vec::new();
            for (i, event) in Event::all_of(O1_STREAM.as_bytes()).iter().enumerate() {
                passed.push(reader.event(event));
                // The clock starts at "Hello", not at the empty first content.
                assert_eq!(
                    reader.usage.first_output.is_some(),
                    i >= 1,
                    "after event {i}"
                );
            }
            assert_eq!(
                passed,
                [true, true, true, !drop_usage_chunk, true],
                "only the usage chunk Gatekeeper asked for is dropped"
            );
            let mut usage = reader.take_usage();
            assert!(usage.first_output.take().is_some());
            assert_eq!(
                usage,
                Usage {
                    response_id: Some("chatcmpl-123".into()),
                    model: Some("gpt-6.2-astra".into()),
                    input_tokens: Some(9),
                    output_tokens: Some(12),
                    cache_read_input_tokens: Some(4),
                    cache_write_input_tokens: Some(2),
                    first_output: None,
                }
            );
        }
    }

    #[test]
    fn only_one_usage_chunk_is_dropped() {
        let usage_chunk = concat!(
            r#"data: {"id":"c","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1}}"#,
            "\n\n"
        );
        let mut reader = Reader::openai(true);
        let passed: Vec<bool> = Event::all_of([usage_chunk, usage_chunk].concat().as_bytes())
            .iter()
            .map(|event| reader.event(event))
            .collect();
        assert_eq!(passed, [false, true]);
    }

    #[test]
    fn only_a_chunk_with_usage_and_no_choices_is_the_usage_chunk() {
        // Usage riding on a chunk that still has a choice, and a chunk with
        // no choices and no usage: neither is the usage chunk O1 describes,
        // and both may carry something the client needs.
        let stream = concat!(
            r#"data: {"id":"c","choices":[{"index":0,"delta":{"content":"Hi"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}"#,
            "\n\n",
            r#"data: {"id":"c","choices":[],"usage":null}"#,
            "\n\n",
        );
        let mut reader = Reader::openai(true);
        let passed: Vec<bool> = Event::all_of(stream.as_bytes())
            .iter()
            .map(|event| reader.event(event))
            .collect();
        assert_eq!(passed, [true, true]);
        // The usage the first one carried is still read.
        assert_eq!(reader.usage.input_tokens, Some(1));
    }

    #[test]
    fn each_kind_of_output_starts_the_clock() {
        for (delta, output) in [
            (r#"{"content":"x"}"#, true),
            (r#"{"refusal":"I can't help with that."}"#, true),
            (
                r#"{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"f","arguments":""}}]}"#,
                true,
            ),
            (r#"{"function_call":{"name":"f","arguments":""}}"#, true),
            (
                r#"{"audio":{"id":"a","data":"","expires_at":1,"transcript":""}}"#,
                true,
            ),
            (r#"{"role":"assistant","content":""}"#, false),
            (
                r#"{"content":null,"refusal":null,"tool_calls":null,"function_call":null,"audio":null}"#,
                false,
            ),
            (r#"{"tool_calls":[]}"#, false),
            ("{}", false),
        ] {
            let chunk = format!(r#"data: {{"choices":[{{"index":0,"delta":{delta}}}]}}"#) + "\n\n";
            let mut usage = Usage::default();
            for event in Event::all_of(chunk.as_bytes()) {
                read_event(&event, &mut usage).expect("a readable chunk");
            }
            assert_eq!(usage.first_output.is_some(), output, "{delta}");
        }
    }

    #[test]
    fn an_unreadable_event_passes_and_reading_goes_on() {
        let stream = concat!(
            "data: {not json\n\n",
            r#"data: {"id":"c","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":4}}"#,
            "\n\n"
        );
        let mut reader = Reader::openai(false);
        let passed: Vec<bool> = Event::all_of(stream.as_bytes())
            .iter()
            .map(|event| reader.event(event))
            .collect();
        assert_eq!(passed, [true, true]);
        assert_eq!(reader.usage.input_tokens, Some(3));
        assert_eq!(reader.usage.output_tokens, Some(4));
    }

    #[test]
    fn a_whole_completion_gives_the_tokens_and_model() {
        let body = concat!(
            r#"{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"gpt-6-luna","#,
            r#""choices":[{"index":0,"message":{"role":"assistant","content":"Hi"},"finish_reason":"stop"}],"#,
            r#""usage":{"prompt_tokens":20,"completion_tokens":5,"total_tokens":25,"#,
            r#""prompt_tokens_details":{"cached_tokens":8,"cache_write_tokens":3}},"service_tier":"default"}"#
        );
        let mut usage = Usage::default();
        read_reply(body.as_bytes(), &mut usage).expect("a readable completion");
        assert_eq!(
            usage,
            Usage {
                response_id: Some("chatcmpl-1".into()),
                model: Some("gpt-6-luna".into()),
                input_tokens: Some(20),
                output_tokens: Some(5),
                cache_read_input_tokens: Some(8),
                cache_write_input_tokens: Some(3),
                first_output: None,
            }
        );
    }
}
