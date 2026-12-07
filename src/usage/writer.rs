//! The usage writer: prices each finished exchange and writes its row to
//! `usage_events`, off the response path.
//!
//! An exchange hands its record to a [`Sink`], a bounded channel that never
//! waits: when it is full, or the writer has stopped, the record is dropped
//! with a warning and the client's response is untouched. One task drains it
//! in order. It runs the migrations first, retrying every 5 s until Postgres
//! answers, so the gateway still starts and serves while Postgres is down
//! (S0); records wait in the channel meanwhile. Gateways that start together
//! are safe: sqlx takes a Postgres advisory lock while it migrates.

use std::time::Duration;

use sqlx::{PgPool, migrate::MigrateError};
use tokio::sync::mpsc::{self, error::TrySendError};
use uuid::Uuid;

use super::{
    Outcome, Provider, RequestFacts, Surcharge, Usage,
    prices::{AnthropicTokens, Cost, NoCost, OpenAiTokens, Prices},
};
use crate::auth::Caller;

/// How many finished exchanges can wait for the writer.
const QUEUE: usize = 1024;

/// How long the writer waits before it tries the migrations again.
const MIGRATE_RETRY: Duration = Duration::from_secs(5);

/// A finished exchange, as its guard hands it over.
#[derive(Debug)]
pub(crate) struct Finished {
    pub(super) provider: Provider,
    /// Whose key the request carried.
    pub(super) caller: Caller,
    pub(super) streamed: bool,
    /// The HTTP status the client got, if it got one.
    pub(super) status: Option<u16>,
    pub(super) outcome: Outcome,
    pub(super) usage: Usage,
    pub(super) request: RequestFacts,
    /// From the request's arrival to the end of the exchange.
    pub(super) latency: Duration,
    /// From the request's arrival to the first event that carried output.
    pub(super) ttft: Option<Duration>,
}

/// Where finished exchanges go. Clones share one channel.
#[derive(Clone)]
pub(crate) struct Sink(mpsc::Sender<Finished>);

impl Sink {
    /// Queues a finished exchange without waiting. A full queue, or a writer
    /// that has stopped, drops it with a warning.
    pub(super) fn send(&self, finished: Finished) {
        if let Err(err) = self.0.try_send(finished) {
            let reason = match err {
                TrySendError::Full(_) => "the writer's queue is full",
                TrySendError::Closed(_) => "the writer has stopped",
            };
            tracing::warn!(reason, "usage row dropped");
        }
    }
}

/// Starts the writer on the current Tokio runtime and returns the sink that
/// feeds it.
pub(crate) fn start(db: PgPool, prices: Prices) -> Sink {
    let (sender, receiver) = mpsc::channel(QUEUE);
    tokio::spawn(write_rows(db, prices, receiver));
    Sink(sender)
}

async fn write_rows(db: PgPool, prices: Prices, mut finished: mpsc::Receiver<Finished>) {
    migrate(&db).await;
    while let Some(finished) = finished.recv().await {
        let row = Row::new(finished, &prices);
        if let Err(err) = row.insert(&db).await {
            let (kind, code) = error_kind(&err);
            tracing::warn!(
                kind,
                code = code.as_deref(),
                "could not write a usage row; it is dropped"
            );
        }
    }
}

/// Runs the migrations, trying again every 5 s until they succeed. Only the
/// first failure is a warning, so a long outage does not fill the log.
async fn migrate(db: &PgPool) {
    let mut failed = false;
    loop {
        match sqlx::migrate!().run(db).await {
            Ok(()) => {
                if failed {
                    tracing::info!("usage table migrated; writing usage rows");
                }
                return;
            }
            Err(err) => {
                let (kind, code) = migrate_error_kind(&err);
                let code = code.as_deref();
                if failed {
                    tracing::debug!(kind, code, "still cannot migrate the usage table");
                } else {
                    tracing::warn!(
                        kind,
                        code,
                        retry_secs = MIGRATE_RETRY.as_secs(),
                        "cannot migrate the usage table yet; usage rows wait until it can"
                    );
                }
                failed = true;
                tokio::time::sleep(MIGRATE_RETRY).await;
            }
        }
    }
}

/// A sqlx error's kind, and Postgres's SQLSTATE code for a database error.
/// Never the message: Postgres can quote the row it refused.
pub(crate) fn error_kind(err: &sqlx::Error) -> (&'static str, Option<String>) {
    match err {
        sqlx::Error::Database(err) => ("database", err.code().map(|code| code.into_owned())),
        sqlx::Error::Io(_) => ("io", None),
        sqlx::Error::Tls(_) => ("tls", None),
        sqlx::Error::Protocol(_) => ("protocol", None),
        sqlx::Error::PoolTimedOut => ("pool_timed_out", None),
        sqlx::Error::PoolClosed => ("pool_closed", None),
        sqlx::Error::Configuration(_) => ("configuration", None),
        _ => ("other", None),
    }
}

fn migrate_error_kind(err: &MigrateError) -> (&'static str, Option<String>) {
    match err {
        MigrateError::Execute(err) | MigrateError::ExecuteMigration(err, _) => error_kind(err),
        _ => ("migration", None),
    }
}

/// One `usage_events` row.
#[derive(Debug, PartialEq, Eq)]
struct Row {
    provider: &'static str,
    model: Option<String>,
    response_id: Option<String>,
    streamed: bool,
    status: Option<i16>,
    outcome: &'static str,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    cache_read_input_tokens: Option<i64>,
    cache_write_input_tokens: Option<i64>,
    cost_micro_usd: Option<i64>,
    /// The price table's `as_of`, `YYYY-MM-DD`; Postgres reads it as a date.
    price_date: Option<String>,
    latency_ms: i32,
    ttft_ms: Option<i32>,
    team_id: Uuid,
    key_id: Uuid,
}

impl Row {
    /// The row for a finished exchange, priced from `prices`. A row whose
    /// reply reported usage but that has no price logs why.
    fn new(finished: Finished, prices: &Prices) -> Self {
        let (cost_micro_usd, price_date) = match price(&finished, prices) {
            Ok(cost) => (Some(cost.micro_usd), Some(cost.as_of.to_owned())),
            Err(unpriced) => {
                unpriced.log(finished.provider);
                (None, None)
            }
        };
        let Finished {
            provider,
            caller,
            streamed,
            status,
            outcome,
            usage,
            request,
            latency,
            ttft,
        } = finished;
        Self {
            provider: provider.as_str(),
            model: usage.model.or(request.model),
            response_id: usage.response_id,
            streamed,
            status: status.and_then(|status| i16::try_from(status).ok()),
            outcome: outcome.as_str(),
            input_tokens: usage.input_tokens.and_then(column_count),
            output_tokens: usage.output_tokens.and_then(column_count),
            cache_read_input_tokens: usage.cache_read_input_tokens.and_then(column_count),
            cache_write_input_tokens: usage.cache_write_input_tokens.and_then(column_count),
            cost_micro_usd,
            price_date,
            latency_ms: column_millis(latency),
            ttft_ms: ttft.map(column_millis),
            team_id: caller.team_id,
            key_id: caller.key_id,
        }
    }

    async fn insert(&self, db: &PgPool) -> Result<(), sqlx::Error> {
        sqlx::query!(
            r#"
            INSERT INTO usage_events (
                provider, model, response_id, streamed, status, outcome,
                input_tokens, output_tokens,
                cache_read_input_tokens, cache_write_input_tokens,
                cost_micro_usd, price_date, latency_ms, ttft_ms, team_id, key_id
            )
            VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::text::date, $13, $14,
                $15, $16
            )
            "#,
            self.provider,
            self.model,
            self.response_id,
            self.streamed,
            self.status,
            self.outcome,
            self.input_tokens,
            self.output_tokens,
            self.cache_read_input_tokens,
            self.cache_write_input_tokens,
            self.cost_micro_usd,
            self.price_date,
            self.latency_ms,
            self.ttft_ms,
            self.team_id,
            self.key_id,
        )
        .execute(db)
        .await?;
        Ok(())
    }
}

/// A token count as a `BIGINT`. A count past `i64::MAX` cannot be real, and
/// is stored as unknown.
fn column_count(tokens: u64) -> Option<i64> {
    i64::try_from(tokens).ok()
}

/// Whole milliseconds as an `INTEGER`, saturating (at about 24 days).
fn column_millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

/// Why a row has no cost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unpriced {
    /// The reply reported no token counts: an error reply, or no reply.
    NoUsage,
    /// The exchange did not complete, so the reply's final usage never
    /// arrived.
    Incomplete,
    /// The usage leaves out the input or the output count.
    MissingCount,
    /// OpenAI: the reply named no service tier.
    UnknownTier,
    /// Anthropic: the request could not be read, so the surcharges it asks
    /// for are unknown.
    UnreadRequest,
    /// A surcharge the price table does not carry.
    Surcharge(Surcharge),
    /// The price table lists none of the models.
    UnknownModel,
    /// The counts cannot be right: cached and written tokens above the
    /// prompt, cache writes whose 5-minute and 1-hour shares do not add up, or
    /// a total too large to price.
    ImpossibleCounts,
}

impl Unpriced {
    fn as_str(self) -> &'static str {
        match self {
            Self::NoUsage => "no_usage",
            Self::Incomplete => "incomplete",
            Self::MissingCount => "missing_count",
            Self::UnknownTier => "unknown_service_tier",
            Self::UnreadRequest => "unread_request",
            Self::Surcharge(surcharge) => surcharge.as_str(),
            Self::UnknownModel => "unknown_model",
            Self::ImpossibleCounts => "impossible_counts",
        }
    }

    /// Says why a row with usage has no cost: at info level when the exchange
    /// was cut short, which the exchange's own line already reports, and as a
    /// warning when the price table or the reply is the reason. Never names
    /// the model, which can come from the request body.
    fn log(self, provider: Provider) {
        let provider = provider.as_str();
        let reason = self.as_str();
        match self {
            Self::NoUsage => {}
            Self::Incomplete => tracing::info!(provider, reason, "usage row has no cost"),
            _ => tracing::warn!(provider, reason, "usage row has no cost"),
        }
    }
}

/// The row's cost from the dated price table, or why it has none. A cost is
/// known only for a completed exchange whose reply reported its input and
/// output counts, with no surcharge the table lacks: otherwise it stays NULL
/// and the tokens are kept (S1 answer 4). A cache count the reply leaves out
/// counts as none: providers leave out what did not happen, as A1's own
/// stream does with every cache count.
fn price<'p>(finished: &Finished, prices: &'p Prices) -> Result<Cost<'p>, Unpriced> {
    let usage = &finished.usage;
    let counts = [
        usage.input_tokens,
        usage.output_tokens,
        usage.cache_read_input_tokens,
        usage.cache_write_input_tokens,
    ];
    if counts.iter().all(Option::is_none) {
        return Err(Unpriced::NoUsage);
    }
    if finished.outcome != Outcome::Completed {
        return Err(Unpriced::Incomplete);
    }
    if let Some(surcharge) = finished.request.surcharge.or(usage.surcharge) {
        return Err(Unpriced::Surcharge(surcharge));
    }
    let required = |tokens: Option<u64>| tokens.ok_or(Unpriced::MissingCount);
    let cache = |tokens: Option<u64>| tokens.unwrap_or(0);
    // The reply's model first, then the request's (item 5, "Lookup").
    let ids: Vec<&str> = [usage.model.as_deref(), finished.request.model.as_deref()]
        .into_iter()
        .flatten()
        .collect();
    let cost = match finished.provider {
        Provider::OpenAi => {
            if !usage.standard_tier {
                return Err(Unpriced::UnknownTier);
            }
            let tokens = OpenAiTokens {
                prompt: required(usage.input_tokens)?,
                cached: cache(usage.cache_read_input_tokens),
                written: cache(usage.cache_write_input_tokens),
                completion: required(usage.output_tokens)?,
            };
            prices.openai_cost(&ids, &tokens)
        }
        Provider::Anthropic => {
            if !finished.request.readable {
                return Err(Unpriced::UnreadRequest);
            }
            let written = cache(usage.cache_write_input_tokens);
            // Without a split every write counts as 5-minute, the default
            // lifetime (item 5).
            let (write_5m, write_1h) = match usage.cache_writes_by_lifetime {
                None => (written, 0),
                Some((five_minutes, one_hour))
                    if five_minutes.checked_add(one_hour) == Some(written) =>
                {
                    (five_minutes, one_hour)
                }
                Some(_) => return Err(Unpriced::ImpossibleCounts),
            };
            let tokens = AnthropicTokens {
                input: required(usage.input_tokens)?,
                cache_read: cache(usage.cache_read_input_tokens),
                write_5m,
                write_1h,
                output: required(usage.output_tokens)?,
            };
            prices.anthropic_cost(&ids, &tokens)
        }
    };
    cost.map_err(|no_cost| match no_cost {
        NoCost::UnknownModel => Unpriced::UnknownModel,
        NoCost::ImpossibleCounts => Unpriced::ImpossibleCounts,
    })
}

/// A sink and the receiving end of its channel, for tests to read what an
/// exchange hands over.
#[cfg(test)]
pub(crate) fn test_sink() -> (Sink, mpsc::Receiver<Finished>) {
    let (sender, receiver) = mpsc::channel(QUEUE);
    (Sink(sender), receiver)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::auth::TEST_CALLER;

    fn fixture_prices() -> Prices {
        Prices::load(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/prices.toml"))
            .expect("the fixture price table loads")
    }

    /// A completed OpenAI exchange on the fixture's `test-gpt`, standard tier,
    /// every count reported.
    fn openai() -> Finished {
        Finished {
            provider: Provider::OpenAi,
            caller: TEST_CALLER,
            streamed: true,
            status: Some(200),
            outcome: Outcome::Completed,
            usage: Usage {
                response_id: Some("chatcmpl-1".into()),
                model: Some("test-gpt".into()),
                input_tokens: Some(1_000),
                output_tokens: Some(50),
                cache_read_input_tokens: Some(200),
                cache_write_input_tokens: Some(100),
                standard_tier: true,
                ..Usage::default()
            },
            request: RequestFacts {
                model: Some("test-gpt".into()),
                surcharge: None,
                readable: true,
            },
            latency: Duration::from_millis(1_234),
            ttft: Some(Duration::from_millis(56)),
        }
    }

    /// A completed Anthropic exchange on the fixture's `test-claude`, its
    /// cache writes split 150 / 50 between the lifetimes.
    fn anthropic() -> Finished {
        Finished {
            provider: Provider::Anthropic,
            usage: Usage {
                response_id: Some("msg_1".into()),
                model: Some("test-claude".into()),
                input_tokens: Some(100),
                output_tokens: Some(40),
                cache_read_input_tokens: Some(1_000),
                cache_write_input_tokens: Some(200),
                cache_writes_by_lifetime: Some((150, 50)),
                ..Usage::default()
            },
            request: RequestFacts {
                model: Some("test-claude".into()),
                surcharge: None,
                readable: true,
            },
            ..openai()
        }
    }

    fn cost_of(finished: &Finished) -> Result<(i64, String), Unpriced> {
        let prices = fixture_prices();
        price(finished, &prices).map(|cost| (cost.micro_usd, cost.as_of.to_owned()))
    }

    #[test]
    fn a_completed_openai_exchange_is_priced_from_its_counts() {
        // test-gpt: input 2.00, cached 0.50, write 2.50, output 8.00 per MTok.
        // 700 x 2 + 200 x 0.50 + 100 x 2.50 + 50 x 8 = 2,150 micro-dollars.
        assert_eq!(cost_of(&openai()), Ok((2_150, "2026-01-01".into())));
    }

    #[test]
    fn a_completed_anthropic_exchange_prices_each_cache_lifetime() {
        // test-claude: input 3, 5m write 3.75, 1h write 6, read 0.30,
        // output 15 per MTok. 100 x 3 + 150 x 3.75 + 50 x 6 + 1,000 x 0.30
        // + 40 x 15 = 2,062.5, rounded half up to 2,063.
        assert_eq!(cost_of(&anthropic()), Ok((2_063, "2026-01-02".into())));
    }

    #[test]
    fn anthropic_writes_without_a_split_count_as_5_minute() {
        let mut finished = anthropic();
        finished.usage.cache_writes_by_lifetime = None;
        // 100 x 3 + 200 x 3.75 + 1,000 x 0.30 + 40 x 15 = 1,950.
        assert_eq!(cost_of(&finished), Ok((1_950, "2026-01-02".into())));
    }

    #[test]
    fn a_split_that_does_not_add_up_has_no_cost() {
        let mut finished = anthropic();
        finished.usage.cache_writes_by_lifetime = Some((150, 49));
        assert_eq!(cost_of(&finished), Err(Unpriced::ImpossibleCounts));
        finished.usage.cache_writes_by_lifetime = Some((u64::MAX, 2));
        assert_eq!(cost_of(&finished), Err(Unpriced::ImpossibleCounts));
    }

    #[test]
    fn cache_counts_left_out_count_as_none() {
        let mut finished = openai();
        finished.usage.cache_read_input_tokens = None;
        finished.usage.cache_write_input_tokens = None;
        // 1,000 x 2 + 50 x 8 = 2,400.
        assert_eq!(cost_of(&finished), Ok((2_400, "2026-01-01".into())));
        let mut finished = anthropic();
        finished.usage.cache_read_input_tokens = None;
        finished.usage.cache_write_input_tokens = None;
        finished.usage.cache_writes_by_lifetime = None;
        // 100 x 3 + 40 x 15 = 900.
        assert_eq!(cost_of(&finished), Ok((900, "2026-01-02".into())));
    }

    #[test]
    fn input_or_output_left_out_has_no_cost() {
        for mut finished in [openai(), anthropic()] {
            finished.usage.output_tokens = None;
            assert_eq!(cost_of(&finished), Err(Unpriced::MissingCount));
        }
        for mut finished in [openai(), anthropic()] {
            finished.usage.input_tokens = None;
            assert_eq!(cost_of(&finished), Err(Unpriced::MissingCount));
        }
    }

    #[test]
    fn an_exchange_that_did_not_complete_has_no_cost() {
        for outcome in [
            Outcome::UpstreamErrorEvent,
            Outcome::StreamInterrupted,
            Outcome::StreamTimedOut,
            Outcome::ClientDisconnected,
            Outcome::UpstreamUnavailable,
            Outcome::UpstreamTimeout,
            Outcome::UpstreamAuthFailed,
        ] {
            for mut finished in [openai(), anthropic()] {
                finished.outcome = outcome;
                assert_eq!(cost_of(&finished), Err(Unpriced::Incomplete), "{outcome:?}");
            }
        }
    }

    #[test]
    fn a_reply_without_counts_has_no_usage_to_price() {
        for mut finished in [openai(), anthropic()] {
            finished.usage = Usage {
                response_id: Some("id".into()),
                model: Some("test-gpt".into()),
                standard_tier: true,
                ..Usage::default()
            };
            assert_eq!(cost_of(&finished), Err(Unpriced::NoUsage));
        }
    }

    #[test]
    fn a_surcharge_from_the_request_or_the_reply_has_no_cost() {
        let mut finished = anthropic();
        finished.request.surcharge = Some(Surcharge::FastMode);
        assert_eq!(
            cost_of(&finished),
            Err(Unpriced::Surcharge(Surcharge::FastMode))
        );
        let mut finished = anthropic();
        finished.usage.surcharge = Some(Surcharge::WebSearch);
        assert_eq!(
            cost_of(&finished),
            Err(Unpriced::Surcharge(Surcharge::WebSearch))
        );
        let mut finished = openai();
        finished.usage.surcharge = Some(Surcharge::ServiceTier);
        assert_eq!(
            cost_of(&finished),
            Err(Unpriced::Surcharge(Surcharge::ServiceTier))
        );
    }

    #[test]
    fn an_openai_reply_that_names_no_tier_has_no_cost() {
        let mut finished = openai();
        finished.usage.standard_tier = false;
        assert_eq!(cost_of(&finished), Err(Unpriced::UnknownTier));
    }

    #[test]
    fn an_anthropic_request_that_could_not_be_read_has_no_cost() {
        let mut finished = anthropic();
        finished.request.readable = false;
        assert_eq!(cost_of(&finished), Err(Unpriced::UnreadRequest));
    }

    #[test]
    fn the_replys_model_is_priced_before_the_requests() {
        let mut finished = openai();
        // test-gpt-round: 0.50 for input, cached and written, 0.499999 for
        // output: 1,000 x 0.50 + 50 x 0.499999 = 524.99995, rounded to 525.
        finished.usage.model = Some("test-gpt-round".into());
        assert_eq!(cost_of(&finished), Ok((525, "2026-01-01".into())));
        finished.usage.model = Some("not-in-the-table".into());
        assert_eq!(cost_of(&finished), Ok((2_150, "2026-01-01".into())));
        finished.request.model = None;
        assert_eq!(cost_of(&finished), Err(Unpriced::UnknownModel));
    }

    #[test]
    fn the_row_keeps_the_providers_counts_and_falls_back_to_the_requests_model() {
        let prices = fixture_prices();
        let mut finished = openai();
        finished.usage.model = None;
        let row = Row::new(finished, &prices);
        assert_eq!(
            row,
            Row {
                provider: "openai",
                model: Some("test-gpt".into()),
                response_id: Some("chatcmpl-1".into()),
                streamed: true,
                status: Some(200),
                outcome: "completed",
                input_tokens: Some(1_000),
                output_tokens: Some(50),
                cache_read_input_tokens: Some(200),
                cache_write_input_tokens: Some(100),
                cost_micro_usd: Some(2_150),
                price_date: Some("2026-01-01".into()),
                latency_ms: 1_234,
                ttft_ms: Some(56),
                team_id: TEST_CALLER.team_id,
                key_id: TEST_CALLER.key_id,
            }
        );
    }

    #[test]
    fn a_row_without_a_price_or_a_status_keeps_both_null() {
        let prices = fixture_prices();
        let mut finished = anthropic();
        finished.outcome = Outcome::ClientDisconnected;
        finished.status = None;
        finished.ttft = None;
        let row = Row::new(finished, &prices);
        assert_eq!((row.cost_micro_usd, row.price_date), (None, None));
        assert_eq!((row.status, row.ttft_ms), (None, None));
        assert_eq!(row.outcome, "client_disconnected");
        assert_eq!(row.input_tokens, Some(100));
    }

    #[test]
    fn column_values_that_cannot_fit_are_unknown_or_saturate() {
        assert_eq!(column_count(u64::MAX), None);
        assert_eq!(column_count(7), Some(7));
        assert_eq!(
            column_millis(Duration::from_secs(30 * 24 * 3_600)),
            i32::MAX
        );
        assert_eq!(column_millis(Duration::from_micros(1_999)), 1);
    }

    #[test]
    fn a_full_queue_drops_the_record_without_waiting() {
        let (sender, mut receiver) = mpsc::channel(1);
        let sink = Sink(sender);
        sink.send(openai());
        sink.send(anthropic());
        assert_eq!(
            receiver.try_recv().expect("the first record").provider,
            Provider::OpenAi
        );
        assert!(receiver.try_recv().is_err(), "the second was dropped");
    }
}
