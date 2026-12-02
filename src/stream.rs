//! Server-sent events, the format both providers stream in.
//!
//! [`EventSplitter`] cuts the upstream's bytes into events as they arrive. An
//! event is complete at its blank line, and is handed on the moment that line
//! arrives, as the exact bytes the upstream sent: nothing waits for more than
//! the rest of its own event (Rule 4). Fields are read from those same bytes
//! when asked for, so forwarding never re-encodes anything.
//!
//! [`Forward`] is the body of a streamed reply. It passes each event on as the
//! splitter hands it over, notices how the upstream stopped, and ends a stream
//! the upstream left unfinished with one error event in the provider's format.

use std::{
    borrow::Cow,
    collections::VecDeque,
    convert::Infallible,
    future::poll_fn,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use futures_core::Stream;
use serde_json::json;
use tokio::time::{Instant, Sleep, sleep, timeout_at};

use crate::{
    error::AppError,
    usage::{Exchange, Outcome, Reader},
};

/// Largest event held whole. A bigger one is passed on in pieces as it
/// arrives and never parsed; usage never rides in an event that size.
const MAX_EVENT_BYTES: usize = 1024 * 1024;

/// Cuts a stream of server-sent events at each blank line, keeping every byte.
pub(crate) struct EventSplitter {
    /// Bytes of the event in progress, when it spans more than one chunk.
    pending: BytesMut,
    scan: Scan,
    /// True while an event over the limit is being passed through.
    oversized: bool,
    max_event_bytes: usize,
}

/// What the splitter hands on, in stream order.
#[derive(Debug, PartialEq)]
pub(crate) enum Piece {
    /// A complete event.
    Event(Event),
    /// Part of an event too large to hold, passed on as it came, unparsed.
    Passthrough(Bytes),
}

/// One complete event: its bytes exactly as the upstream sent them, blank
/// line included.
#[derive(Debug, PartialEq)]
pub(crate) struct Event {
    raw: Bytes,
}

/// What is left once the upstream has ended.
#[derive(Debug, PartialEq)]
pub(crate) struct Leftover {
    /// The last event, when a lone CR ended it: only a next byte could have
    /// shown whether an LF belonged with that CR.
    pub(crate) event: Option<Event>,
    /// The upstream stopped inside an event. Bytes still held are dropped,
    /// as an SSE client discards an unfinished event anyway.
    pub(crate) cut: bool,
}

/// Where the scan stands, carried from one chunk to the next. Lines end with
/// CRLF, LF or CR, as the SSE specification allows.
#[derive(Clone, Copy, Debug)]
struct Scan {
    /// The next byte starts a line.
    line_start: bool,
    /// The last byte was a CR ending a line: an LF next belongs to it.
    after_cr: bool,
    /// That CR ended a blank line: the event ends after it, or after the LF
    /// that follows it.
    end_after_cr: bool,
}

impl Scan {
    const EVENT_START: Self = Self {
        line_start: true,
        after_cr: false,
        end_after_cr: false,
    };

    /// Reads `bytes` on from the current state. Returns where the current
    /// event ends (it is `bytes[..end]`), or `None` if it goes on past them.
    fn advance(&mut self, bytes: &[u8]) -> Option<usize> {
        for (i, &byte) in bytes.iter().enumerate() {
            if self.after_cr {
                self.after_cr = false;
                if byte == b'\n' {
                    if self.end_after_cr {
                        return Some(i + 1);
                    }
                    continue;
                }
                if self.end_after_cr {
                    return Some(i);
                }
            }
            match byte {
                b'\n' if self.line_start => return Some(i + 1),
                b'\n' => self.line_start = true,
                b'\r' => {
                    self.after_cr = true;
                    self.end_after_cr = self.line_start;
                    self.line_start = true;
                }
                _ => self.line_start = false,
            }
        }
        None
    }
}

impl EventSplitter {
    pub(crate) fn new() -> Self {
        Self::with_limit(MAX_EVENT_BYTES)
    }

    fn with_limit(max_event_bytes: usize) -> Self {
        Self {
            pending: BytesMut::new(),
            scan: Scan::EVENT_START,
            oversized: false,
            max_event_bytes,
        }
    }

    /// Takes the next chunk from the upstream and returns what can be passed
    /// on now, in order. An event inside one chunk is a slice of it, not a
    /// copy: `Bytes` shares the chunk's memory.
    pub(crate) fn push(&mut self, mut chunk: Bytes) -> Vec<Piece> {
        let mut pieces = Vec::new();
        // Each pass takes at least one byte of `chunk`, except when a lone CR
        // at the end of the last chunk ended an event (`end == 0`). That pass
        // hands on the held event and resets the scan, and from a reset scan
        // `advance` always takes a byte, so the loop ends.
        while !chunk.is_empty() {
            let Some(end) = self.scan.advance(&chunk) else {
                if self.oversized {
                    pieces.push(Piece::Passthrough(chunk));
                } else {
                    self.pending.extend_from_slice(&chunk);
                    if self.pending.len() > self.max_event_bytes {
                        self.oversized = true;
                        pieces.push(Piece::Passthrough(self.pending.split().freeze()));
                    }
                }
                break;
            };
            let rest = chunk.split_off(end);
            self.scan = Scan::EVENT_START;
            if self.oversized {
                self.oversized = false;
                if !chunk.is_empty() {
                    pieces.push(Piece::Passthrough(chunk));
                }
            } else if self.pending.is_empty() {
                pieces.push(Piece::Event(Event { raw: chunk }));
            } else {
                self.pending.extend_from_slice(&chunk);
                pieces.push(Piece::Event(Event {
                    raw: self.pending.split().freeze(),
                }));
            }
            chunk = rest;
        }
        pieces
    }

    /// True while an oversized event is being passed through: some of its
    /// bytes have gone out, and its end has not arrived yet.
    pub(crate) fn passing_through(&self) -> bool {
        self.oversized
    }

    /// Called once the upstream has ended. A stream whose lines end with a
    /// lone CR has its last event completed here, since the byte that could
    /// have been an LF never came.
    pub(crate) fn finish(mut self) -> Leftover {
        if self.scan.end_after_cr {
            // A lone CR ended the last event's blank line, so it is complete.
            // An oversized one was already passed on whole.
            let event = (!self.oversized).then(|| Event {
                raw: self.pending.split().freeze(),
            });
            return Leftover { event, cut: false };
        }
        Leftover {
            event: None,
            cut: self.oversized || !self.pending.is_empty(),
        }
    }
}

impl Event {
    /// The event's bytes, exactly as the upstream sent them.
    pub(crate) fn raw(&self) -> &Bytes {
        &self.raw
    }

    /// The `event` field. The last one counts, as in the SSE specification.
    pub(crate) fn name(&self) -> Option<&[u8]> {
        self.fields()
            .filter(|(name, _)| *name == b"event")
            .map(|(_, value)| value)
            .last()
    }

    /// The `data` field: every data line's value, joined with LF, as in the
    /// SSE specification. `None` when the event has no data line. One line,
    /// the usual case, is borrowed rather than copied.
    pub(crate) fn data(&self) -> Option<Cow<'_, [u8]>> {
        let mut values = self
            .fields()
            .filter(|(name, _)| *name == b"data")
            .map(|(_, value)| value);
        let first = values.next()?;
        let Some(second) = values.next() else {
            return Some(Cow::Borrowed(first));
        };
        let mut joined = [first, second].join(&b'\n');
        for value in values {
            joined.push(b'\n');
            joined.extend_from_slice(value);
        }
        Some(Cow::Owned(joined))
    }

    /// `(name, value)` for each field line. Comment lines (starting with a
    /// colon) and blank lines are skipped. One space after the colon is not
    /// part of the value; a line with no colon is a name with an empty value.
    fn fields(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        lines(&self.raw)
            .filter(|line| !line.is_empty() && line[0] != b':')
            .map(|line| match line.iter().position(|&byte| byte == b':') {
                Some(colon) => {
                    let value = &line[colon + 1..];
                    (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
                }
                None => (line, &[][..]),
            })
    }
}

/// The lines of `bytes`, split at CRLF, LF or CR, without their line ends.
fn lines(mut rest: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let end = rest
            .iter()
            .position(|&byte| byte == b'\n' || byte == b'\r')
            .unwrap_or(rest.len());
        let line = &rest[..end];
        let line_end = match rest.get(end..end + 2) {
            Some(b"\r\n") => 2,
            _ => usize::from(end < rest.len()),
        };
        rest = &rest[end + line_end..];
        Some(line)
    })
}

/// Which provider's stream this is: how its last event and its own error
/// events look, and how Gatekeeper's error event must look to its SDK.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Protocol {
    /// Unnamed `data:` events, ending with `data: [DONE]`.
    OpenAi,
    /// Named events, ending with `message_stop`.
    Anthropic,
}

/// Why Gatekeeper ends a stream with its own error event.
#[derive(Clone, Copy, Debug)]
enum StreamError {
    /// The upstream broke off, or ended without its final event.
    Unavailable,
    /// The upstream went quiet past the idle timeout.
    Timeout,
}

impl Protocol {
    /// True for the upstream's own last event.
    fn is_final(self, event: &Event) -> bool {
        match self {
            // The OpenAI SDK stops at data that starts with "[DONE]".
            Self::OpenAi => event.data().is_some_and(|data| data.starts_with(b"[DONE]")),
            // The last event of an Anthropic message stream.
            Self::Anthropic => event.name().is_some_and(|name| name == b"message_stop"),
        }
    }

    /// True for an error event the provider sent itself.
    fn is_error(self, event: &Event) -> bool {
        match self {
            // A JSON object with a non-null `error`: the shape of OpenAI's
            // own error events, which its SDK raises.
            Self::OpenAi => event.data().is_some_and(|data| {
                serde_json::from_slice::<serde_json::Value>(&data)
                    .is_ok_and(|json| json.get("error").is_some_and(|error| !error.is_null()))
            }),
            // The Anthropic SDK raises any event named `error`.
            Self::Anthropic => event.name().is_some_and(|name| name == b"error"),
        }
    }

    /// Gatekeeper's own error event, shaped so this provider's SDK raises it.
    fn error_event(self, error: StreamError) -> Bytes {
        let (kind, message) = match error {
            StreamError::Unavailable => (
                "upstream_unavailable",
                "the upstream provider stopped before the end of the stream",
            ),
            StreamError::Timeout => (
                "upstream_timeout",
                "the upstream provider went quiet mid-stream",
            ),
        };
        let error = json!({ "type": kind, "message": message });
        match self {
            Self::OpenAi => Bytes::from(format!("data: {}\n\n", json!({ "error": error }))),
            // Anthropic's documented shape for an error mid-stream.
            Self::Anthropic => Bytes::from(format!(
                "event: error\ndata: {}\n\n",
                json!({ "type": "error", "error": error })
            )),
        }
    }
}

type Upstream = Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>> + Send>>;

/// How the upstream's stream stopped.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// It ended.
    Ended,
    /// Its connection broke.
    Broke,
    /// It went quiet past the idle timeout.
    Idle,
}

/// The body of a streamed reply: the upstream's events, passed on one by one
/// as each completes. Dropping it (hyper does when the client leaves) drops
/// the upstream response, which closes that connection at once, so the
/// provider stops generating tokens nobody will read.
pub(crate) struct Forward {
    /// `None` once the upstream has stopped.
    upstream: Option<Upstream>,
    /// `None` once the upstream has stopped.
    splitter: Option<EventSplitter>,
    protocol: Protocol,
    /// Reads the reply's usage from each event, and names the one event the
    /// client must not get.
    reader: Reader,
    idle: Duration,
    /// Fires when the upstream has been quiet for `idle`; reset by each chunk.
    idle_timer: Pin<Box<Sleep>>,
    /// Bytes ready to go to the client, in order.
    ready: VecDeque<Bytes>,
    /// The upstream has sent at least one event (or a piece of one).
    started: bool,
    saw_final: bool,
    last_event: Option<Event>,
    /// Set when the upstream stops, until the ending is decided.
    stopped: Option<Stop>,
    /// The upstream stopped inside an event whose first bytes have gone out
    /// (an oversized one), so the client's parser is still inside it.
    inside_event: bool,
    /// Learns how the stream ended. Attached once the stream is answered.
    exchange: Option<Exchange>,
}

impl Forward {
    pub(crate) fn new(response: reqwest::Response, reader: Reader, idle: Duration) -> Self {
        Self {
            upstream: Some(Box::pin(response.bytes_stream())),
            splitter: Some(EventSplitter::new()),
            protocol: reader.protocol(),
            reader,
            idle,
            idle_timer: Box::pin(sleep(idle)),
            ready: VecDeque::new(),
            started: false,
            saw_final: false,
            last_event: None,
            stopped: None,
            inside_event: false,
            exchange: None,
        }
    }

    /// Reads the upstream until its first event has arrived, by `deadline`.
    /// Gatekeeper sends its status and headers only after this, so a failure
    /// before it is still a clean 502 or 504; it is also the "before the
    /// first byte" line that S4's failover needs.
    pub(crate) async fn first_event(&mut self, deadline: Instant) -> Result<(), AppError> {
        while !self.started {
            let Some(upstream) = self.upstream.as_mut() else {
                tracing::warn!("upstream ended its stream before the first event");
                return Err(AppError::UpstreamUnavailable);
            };
            match timeout_at(deadline, poll_fn(|cx| upstream.as_mut().poll_next(cx))).await {
                Ok(Some(Ok(chunk))) => self.take_chunk(chunk),
                Ok(Some(Err(err))) => return Err(err.into()),
                Ok(None) => self.upstream_stopped(Stop::Ended),
                Err(_) => {
                    tracing::warn!("upstream sent no event within the first-byte timeout");
                    return Err(AppError::UpstreamTimeout);
                }
            }
        }
        Ok(())
    }

    /// Hands the stream the exchange that learns how it ends.
    pub(crate) fn attach(&mut self, exchange: Exchange) {
        self.exchange = Some(exchange);
    }

    fn take_chunk(&mut self, chunk: Bytes) {
        self.idle_timer.as_mut().reset(Instant::now() + self.idle);
        let pieces = match self.splitter.as_mut() {
            Some(splitter) => splitter.push(chunk),
            None => return,
        };
        for piece in pieces {
            self.take_piece(piece);
        }
    }

    fn take_piece(&mut self, piece: Piece) {
        self.started = true;
        match piece {
            Piece::Event(event) => {
                self.saw_final |= self.protocol.is_final(&event);
                if self.reader.event(&event) {
                    self.ready.push_back(event.raw().clone());
                }
                self.last_event = Some(event);
            }
            Piece::Passthrough(bytes) => self.ready.push_back(bytes),
        }
    }

    /// Drops the upstream, which closes its connection if it is still open,
    /// and takes the last event if a lone CR completed it. A partial event
    /// that has not gone out is dropped: half an event never reaches the
    /// client.
    fn upstream_stopped(&mut self, stop: Stop) {
        self.upstream = None;
        if let Some(splitter) = self.splitter.take() {
            let passing_through = splitter.passing_through();
            let leftover = splitter.finish();
            self.inside_event = leftover.cut && passing_through;
            if let Some(event) = leftover.event {
                self.take_piece(Piece::Event(event));
            }
        }
        self.stopped = Some(stop);
    }

    /// Decides how the stream ended once the upstream has stopped, and adds
    /// Gatekeeper's error event when the upstream's own end is missing. An
    /// error event the provider sent itself is left to speak for itself.
    fn conclude(&mut self, stop: Stop) {
        let outcome = if self.saw_final {
            Outcome::Completed
        } else if self
            .last_event
            .as_ref()
            .is_some_and(|event| self.protocol.is_error(event))
        {
            Outcome::UpstreamErrorEvent
        } else if let Stop::Idle = stop {
            tracing::warn!("upstream went quiet past the idle timeout mid-stream");
            self.push_error_event(StreamError::Timeout);
            Outcome::StreamTimedOut
        } else {
            tracing::warn!(?stop, "upstream stopped before the end of its stream");
            self.push_error_event(StreamError::Unavailable);
            Outcome::StreamInterrupted
        };
        if let Some(mut exchange) = self.exchange.take() {
            exchange.record(self.reader.take_usage());
            exchange.finish(outcome);
        }
    }

    /// Queues Gatekeeper's error event. When the client's parser is inside an
    /// event the upstream never finished, a blank line ends that event first,
    /// so Gatekeeper's event is read on its own: without it, a cut comment
    /// line would swallow the error event and the stream would end silently.
    fn push_error_event(&mut self, error: StreamError) {
        if self.inside_event {
            self.ready.push_back(Bytes::from_static(b"\n\n"));
        }
        self.ready.push_back(self.protocol.error_event(error));
    }
}

impl Stream for Forward {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Every field is `Unpin` (the timer and the upstream are boxed), so
        // the pinned stream can be used as a plain `&mut`.
        let this = self.get_mut();
        loop {
            if let Some(bytes) = this.ready.pop_front() {
                return Poll::Ready(Some(Ok(bytes)));
            }
            if let Some(stop) = this.stopped.take() {
                this.conclude(stop);
                continue;
            }
            let Some(upstream) = this.upstream.as_mut() else {
                return Poll::Ready(None);
            };
            match upstream.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(chunk))) => this.take_chunk(chunk),
                Poll::Ready(Some(Err(err))) => {
                    tracing::warn!(error = ?err, "upstream stream broke");
                    this.upstream_stopped(Stop::Broke);
                }
                Poll::Ready(None) => this.upstream_stopped(Stop::Ended),
                // Nothing yet: wait for the next chunk or the idle timer,
                // whichever comes first. Both have registered the waker.
                Poll::Pending => match this.idle_timer.as_mut().poll(cx) {
                    Poll::Ready(()) => this.upstream_stopped(Stop::Idle),
                    Poll::Pending => return Poll::Pending,
                },
            }
        }
    }
}

/// A stream dropped before it ended (the client left) still hands its
/// exchange the usage read so far, which is then logged with the exchange.
impl Drop for Forward {
    fn drop(&mut self) {
        if let Some(exchange) = self.exchange.as_mut() {
            exchange.record(self.reader.take_usage());
        }
    }
}

#[cfg(test)]
impl Event {
    /// The events of `stream`, which ends with a blank line, as the
    /// splitter hands them on.
    pub(crate) fn all_of(stream: &[u8]) -> Vec<Self> {
        EventSplitter::new()
            .push(Bytes::copy_from_slice(stream))
            .into_iter()
            .map(|piece| match piece {
                Piece::Event(event) => event,
                Piece::Passthrough(_) => panic!("test events are small"),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stream shaped like both providers': named events, unnamed data
    /// events, a comment and the OpenAI end marker.
    const SAMPLE: &[u8] = b"event: message_start\ndata: {\"type\":\"message_start\"}\n\n: keep-alive\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\nevent: ping\ndata: {\"type\": \"ping\"}\n\ndata: [DONE]\n\n";

    /// Feeds `chunks` in order and returns every piece and the leftover.
    fn split(chunks: &[&[u8]]) -> (Vec<Piece>, Leftover) {
        split_with(EventSplitter::new(), chunks)
    }

    fn split_with(mut splitter: EventSplitter, chunks: &[&[u8]]) -> (Vec<Piece>, Leftover) {
        let mut pieces = Vec::new();
        for chunk in chunks {
            pieces.extend(splitter.push(Bytes::copy_from_slice(chunk)));
        }
        (pieces, splitter.finish())
    }

    /// Every byte passed on, in order.
    fn joined(pieces: &[Piece]) -> Vec<u8> {
        pieces
            .iter()
            .flat_map(|piece| match piece {
                Piece::Event(event) => event.raw().to_vec(),
                Piece::Passthrough(bytes) => bytes.to_vec(),
            })
            .collect()
    }

    fn data_of(pieces: &[Piece]) -> Vec<Option<String>> {
        pieces
            .iter()
            .filter_map(|piece| match piece {
                Piece::Event(event) => Some(
                    event
                        .data()
                        .map(|data| String::from_utf8(data.into_owned()).expect("UTF-8")),
                ),
                Piece::Passthrough(_) => None,
            })
            .collect()
    }

    #[test]
    fn every_split_point_gives_the_same_events_and_bytes() {
        let (whole, leftover) = split(&[SAMPLE]);
        assert_eq!(whole.len(), 5);
        assert_eq!(joined(&whole), SAMPLE);
        assert_eq!(
            leftover,
            Leftover {
                event: None,
                cut: false
            }
        );

        for at in 0..=SAMPLE.len() {
            let (pieces, leftover) = split(&[&SAMPLE[..at], &SAMPLE[at..]]);
            assert_eq!(pieces, whole, "split at {at}");
            assert!(!leftover.cut, "split at {at}");
        }

        let bytes: Vec<&[u8]> = SAMPLE.chunks(1).collect();
        let (pieces, _) = split(&bytes);
        assert_eq!(pieces, whole, "one byte at a time");
    }

    #[test]
    fn an_event_is_handed_on_as_soon_as_its_blank_line_arrives() {
        let mut splitter = EventSplitter::new();
        assert!(splitter.push(Bytes::from_static(b"data: one\n")).is_empty());
        let pieces = splitter.push(Bytes::from_static(b"\ndata: tw"));
        assert_eq!(data_of(&pieces), [Some("one".to_owned())]);
    }

    #[test]
    fn lf_crlf_and_cr_line_ends_all_end_events() {
        for stream in [
            &b"data: a\n\ndata: b\n\n"[..],
            b"data: a\r\n\r\ndata: b\r\n\r\n",
            b"data: a\r\rdata: b\r\r",
            b"data: a\n\r\ndata: b\r\n\n",
            b"data: a\r\n\ndata: b\n\r\n",
        ] {
            for at in 0..=stream.len() {
                let (mut pieces, leftover) = split(&[&stream[..at], &stream[at..]]);
                assert!(!leftover.cut, "{stream:?} split at {at}");
                pieces.extend(leftover.event.map(Piece::Event));
                assert_eq!(
                    data_of(&pieces),
                    [Some("a".to_owned()), Some("b".to_owned())],
                    "{stream:?} split at {at}"
                );
                assert_eq!(joined(&pieces), stream, "{stream:?} split at {at}");
            }
        }
    }

    #[test]
    fn comment_lines_are_passed_on_and_ignored() {
        let (pieces, _) = split(&[b": ping\n\ndata: x\n: note\n\n"]);
        assert_eq!(data_of(&pieces), [None, Some("x".to_owned())]);
    }

    #[test]
    fn data_lines_are_joined_and_one_leading_space_is_dropped() {
        let (pieces, _) = split(&[
            b"data: a\ndata: b\ndata\n\n",
            b"data:no space\n\n",
            b"data:  two spaces\n\n",
            b"event: only a name\n\n",
        ]);
        assert_eq!(
            data_of(&pieces),
            [
                Some("a\nb\n".to_owned()),
                Some("no space".to_owned()),
                Some(" two spaces".to_owned()),
                None,
            ]
        );
    }

    #[test]
    fn the_last_event_field_names_the_event() {
        let (pieces, _) = split(&[b"event: first\nevent: message_start\ndata: {}\n\n"]);
        let Piece::Event(event) = &pieces[0] else {
            panic!("an event");
        };
        assert_eq!(event.name(), Some(&b"message_start"[..]));
        assert_eq!(event.data().as_deref(), Some(&b"{}"[..]));
    }

    #[test]
    fn an_oversized_event_is_passed_through_and_parsing_resumes_after_it() {
        let big = [b"data: ".as_slice(), &[b'x'; 40], b"\n\n"].concat();
        let stream = [big.as_slice(), b"data: ok\n\n"].concat();
        let chunks: Vec<&[u8]> = stream.chunks(8).collect();

        let (pieces, leftover) = split_with(EventSplitter::with_limit(16), &chunks);

        assert!(!leftover.cut);
        assert_eq!(joined(&pieces), stream);
        let passed_through: Vec<u8> = pieces
            .iter()
            .filter_map(|piece| match piece {
                Piece::Passthrough(bytes) => Some(bytes.to_vec()),
                Piece::Event(_) => None,
            })
            .flatten()
            .collect();
        assert_eq!(passed_through, big);
        assert_eq!(data_of(&pieces), [Some("ok".to_owned())]);
    }

    #[test]
    fn a_stream_that_stops_inside_an_event_says_so() {
        let (pieces, leftover) = split(&[b"data: a\n\ndata: par"]);
        assert_eq!(data_of(&pieces), [Some("a".to_owned())]);
        assert!(leftover.cut);
        assert!(leftover.event.is_none());

        let big = [b"data: ".as_slice(), &[b'x'; 40]].concat();
        let (_, leftover) = split_with(EventSplitter::with_limit(16), &[&big]);
        assert!(leftover.cut, "cut inside an oversized event");
    }
}
