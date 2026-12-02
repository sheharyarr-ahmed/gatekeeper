//! The dated price table, and what a request costs in integer micro-dollars.
//!
//! The table is read once at startup from `GATEKEEPER_PRICES_FILE` (Rule 5:
//! prices live in config with a date, never in code). Each price is written
//! as the provider's pricing page prints it, in USD per million tokens
//! (`"0.10"`), and is parsed exactly into micro-dollars per million tokens:
//! no float ever holds money. $1 per million tokens is 1 micro-dollar per
//! token, so `"0.10"` becomes 100,000.

use std::{collections::HashMap, fs, path::Path};

use anyhow::{Context, bail};
use serde::{Deserialize, Deserializer, de};

/// Micro-dollars in a dollar, and tokens in a million.
const MILLION: u64 = 1_000_000;

/// A price, in micro-dollars per million tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Rate(u64);

impl Rate {
    /// Parses a USD amount as a pricing page prints it: digits, then
    /// optionally a point and one to six digits. Refuses a sign, an exponent,
    /// a space, a seventh decimal place and anything else.
    fn parse(text: &str) -> Option<Self> {
        let (whole, fraction) = match text.split_once('.') {
            Some((_, "")) => return None,
            Some(parts) => parts,
            None => (text, ""),
        };
        let digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
        if whole.is_empty() || !digits(whole) || fraction.len() > 6 || !digits(fraction) {
            return None;
        }
        // Only digits are left, so this fails only past u64.
        let whole: u64 = whole.parse().ok()?;
        let fraction = fraction
            .bytes()
            .chain(std::iter::repeat(b'0'))
            .take(6)
            .fold(0, |micros, digit| micros * 10 + u64::from(digit - b'0'));
        whole.checked_mul(MILLION)?.checked_add(fraction).map(Self)
    }

    /// `tokens` at this rate, in micro-dollars times a million. The product
    /// of two u64 values always fits in a u128.
    fn times(self, tokens: u64) -> u128 {
        u128::from(tokens) * u128::from(self.0)
    }
}

impl<'de> Deserialize<'de> for Rate {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::parse(&text).ok_or_else(|| {
            de::Error::custom(format!(
                "{text:?} is not a USD price like \"0.10\": digits, at most six decimal places, no sign or exponent"
            ))
        })
    }
}

/// An OpenAI model's prices.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenAiRates {
    input: Rate,
    cached_input: Rate,
    cache_write: Rate,
    output: Rate,
}

/// An Anthropic model's prices.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AnthropicRates {
    input: Rate,
    cache_write_5m: Rate,
    cache_write_1h: Rate,
    cache_read: Rate,
    output: Rate,
}

/// The file as written. Unknown keys are refused: a misspelt optional key
/// would otherwise be ignored without a word, and a request priced wrong.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    openai: ProviderFile<OpenAiRates>,
    anthropic: ProviderFile<AnthropicRates>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderFile<R> {
    /// The day the prices were read, `YYYY-MM-DD`.
    as_of: String,
    /// The pricing page they were read from.
    source: String,
    models: Vec<ModelFile<R>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelFile<R> {
    ids: Vec<String>,
    rates: R,
    long_context: Option<LongContext<R>>,
}

/// Higher prices for a prompt above a size, for the models that have them.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LongContext<R> {
    above_prompt_tokens: u64,
    rates: R,
}

#[derive(Clone, Copy, Debug)]
struct Model<R> {
    rates: R,
    long_context: Option<LongContext<R>>,
}

impl<R: Copy> Model<R> {
    /// The rates for a prompt of `prompt_tokens`: every category moves to the
    /// higher prices once the prompt is above the threshold.
    fn rates_for(&self, prompt_tokens: u128) -> R {
        match self.long_context {
            Some(long) if prompt_tokens > u128::from(long.above_prompt_tokens) => long.rates,
            _ => self.rates,
        }
    }
}

/// One provider's prices, by model id.
struct Table<R> {
    as_of: String,
    models: HashMap<String, Model<R>>,
}

impl<R: Copy> Table<R> {
    fn new(provider: &str, file: ProviderFile<R>) -> anyhow::Result<Self> {
        if !is_date(&file.as_of) {
            bail!("{provider}.as_of must be a date written YYYY-MM-DD");
        }
        if !file.source.starts_with("https://") {
            bail!("{provider}.source must be the https URL the prices were read from");
        }
        let mut models = HashMap::new();
        for row in file.models {
            if row.ids.is_empty() {
                bail!("{provider}: every model row needs at least one id");
            }
            let model = Model {
                rates: row.rates,
                long_context: row.long_context,
            };
            for id in row.ids {
                if id.trim().is_empty() {
                    bail!("{provider}: a model id is blank");
                }
                if models.insert(id.clone(), model).is_some() {
                    bail!("{provider}: the model id {id} is listed twice");
                }
            }
        }
        Ok(Self {
            as_of: file.as_of,
            models,
        })
    }

    /// The first of `ids` the table lists, matched exactly. Callers pass the
    /// reply's model, then the request's: a reply may name a dated id the
    /// table does not list.
    fn model(&self, ids: &[&str]) -> Result<&Model<R>, NoCost> {
        ids.iter()
            .find_map(|id| self.models.get(*id))
            .ok_or(NoCost::UnknownModel)
    }

    /// The cost of `parts`, each in micro-dollars times a million: summed
    /// exactly, then rounded half up once for the whole request.
    fn cost(&self, parts: &[u128]) -> Result<Cost<'_>, NoCost> {
        let micro_usd = parts
            .iter()
            .try_fold(0_u128, |sum, part| sum.checked_add(*part))
            .and_then(|sum| sum.checked_add(u128::from(MILLION / 2)))
            .map(|sum| sum / u128::from(MILLION))
            .and_then(|micros| i64::try_from(micros).ok())
            .ok_or(NoCost::ImpossibleCounts)?;
        Ok(Cost {
            micro_usd,
            as_of: &self.as_of,
        })
    }
}

/// True for a real calendar date written `YYYY-MM-DD`.
fn is_date(text: &str) -> bool {
    let number = |part: &str, len: usize| {
        (part.len() == len && part.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| part.parse::<u32>().ok())
            .flatten()
    };
    let mut parts = text.split('-');
    let (Some(year), Some(month), Some(day), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let (Some(year), Some(month), Some(day)) = (number(year, 4), number(month, 2), number(day, 2))
    else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&day)
}

/// The price table for both providers.
pub(crate) struct Prices {
    openai: Table<OpenAiRates>,
    anthropic: Table<AnthropicRates>,
}

/// What an OpenAI usage object reports, in tokens.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct OpenAiTokens {
    /// `prompt_tokens`: every input token, cached and written ones included.
    pub(crate) prompt: u64,
    /// `prompt_tokens_details.cached_tokens`: input read from the cache.
    pub(crate) cached: u64,
    /// `prompt_tokens_details.cache_write_tokens`: input written to it.
    pub(crate) written: u64,
    /// `completion_tokens`.
    pub(crate) completion: u64,
}

/// What an Anthropic usage object reports, in tokens.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct AnthropicTokens {
    /// `input_tokens`: only the input after the last cache breakpoint.
    pub(crate) input: u64,
    /// `cache_read_input_tokens`.
    pub(crate) cache_read: u64,
    /// Cache writes with the 5-minute lifetime, the default.
    pub(crate) write_5m: u64,
    /// Cache writes with the 1-hour lifetime.
    pub(crate) write_1h: u64,
    /// `output_tokens`.
    pub(crate) output: u64,
}

/// A request's cost, and the date of the prices it used.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Cost<'a> {
    pub(crate) micro_usd: i64,
    pub(crate) as_of: &'a str,
}

/// Why a request has no cost. Its usage row keeps the tokens either way.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NoCost {
    /// The model is not in the table.
    UnknownModel,
    /// The counts cannot be right: more cached and written tokens than
    /// prompt tokens, or a cost too large to store.
    ImpossibleCounts,
}

impl Prices {
    /// Reads the table. A missing or invalid file stops startup, and the
    /// error names the file and the problem.
    pub(crate) fn load(path: &Path) -> anyhow::Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("could not read the price table {}", path.display()))?;
        Self::parse(&text)
            .with_context(|| format!("the price table {} is not valid", path.display()))
    }

    fn parse(text: &str) -> anyhow::Result<Self> {
        let file: File = toml::from_str(text)?;
        Ok(Self {
            openai: Table::new("openai", file.openai)?,
            anthropic: Table::new("anthropic", file.anthropic)?,
        })
    }

    /// `(prompt − cached − written) × input + cached × cached_input +
    /// written × cache_write + completion × output`, all at the long-context
    /// rates when the prompt is above the model's threshold. `ids` are the
    /// model ids to try, in order: the reply's model, then the request's.
    pub(crate) fn openai_cost(
        &self,
        ids: &[&str],
        tokens: &OpenAiTokens,
    ) -> Result<Cost<'_>, NoCost> {
        let model = self.openai.model(ids)?;
        let rates = model.rates_for(u128::from(tokens.prompt));
        let uncached = tokens
            .prompt
            .checked_sub(tokens.cached)
            .and_then(|rest| rest.checked_sub(tokens.written))
            .ok_or(NoCost::ImpossibleCounts)?;
        self.openai.cost(&[
            rates.input.times(uncached),
            rates.cached_input.times(tokens.cached),
            rates.cache_write.times(tokens.written),
            rates.output.times(tokens.completion),
        ])
    }

    /// `input × input + writes_5m × cache_write_5m + writes_1h ×
    /// cache_write_1h + cache_read × cache_read + output × output`, all at the
    /// higher tier when the whole prompt (input, cache reads and cache
    /// writes) is above the model's threshold. `ids` are the model ids to
    /// try, in order: the reply's model, then the request's.
    pub(crate) fn anthropic_cost(
        &self,
        ids: &[&str],
        tokens: &AnthropicTokens,
    ) -> Result<Cost<'_>, NoCost> {
        let model = self.anthropic.model(ids)?;
        let prompt = u128::from(tokens.input)
            + u128::from(tokens.cache_read)
            + u128::from(tokens.write_5m)
            + u128::from(tokens.write_1h);
        let rates = model.rates_for(prompt);
        self.anthropic.cost(&[
            rates.input.times(tokens.input),
            rates.cache_write_5m.times(tokens.write_5m),
            rates.cache_write_1h.times(tokens.write_1h),
            rates.cache_read.times(tokens.cache_read),
            rates.output.times(tokens.output),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Prices {
        Prices::parse(include_str!("../../tests/fixtures/prices.toml"))
            .expect("the test fixture loads")
    }

    fn openai(model: &str, prompt: u64, cached: u64, written: u64, completion: u64) -> i64 {
        let tokens = OpenAiTokens {
            prompt,
            cached,
            written,
            completion,
        };
        fixture()
            .openai_cost(&[model], &tokens)
            .expect("a priced model")
            .micro_usd
    }

    fn anthropic(model: &str, tokens: AnthropicTokens) -> i64 {
        fixture()
            .anthropic_cost(&[model], &tokens)
            .expect("a priced model")
            .micro_usd
    }

    #[test]
    fn decimal_prices_parse_exactly_to_micro_dollars() {
        for (text, micros) in [
            ("0.10", 100_000),
            ("0.125", 125_000),
            ("8", 8_000_000),
            ("2.50", 2_500_000),
            ("0.000001", 1),
            ("0.499999", 499_999),
            ("16.00", 16_000_000),
        ] {
            assert_eq!(Rate::parse(text), Some(Rate(micros)), "{text:?}");
        }
    }

    #[test]
    fn decimal_prices_refuse_signs_exponents_blanks_and_a_seventh_place() {
        for text in [
            "",
            " ",
            " 1",
            "1 ",
            "-1",
            "+1",
            "1e3",
            "1E3",
            "1.5e2",
            "0.0000001",
            "1.",
            ".5",
            "1.2.3",
            "1,5",
            "0x10",
            "NaN",
            "inf",
            "١",
        ] {
            assert_eq!(Rate::parse(text), None, "{text:?}");
        }
        // A TOML float is refused too: it is a binary fraction, not a price.
        let file = include_str!("../../tests/fixtures/prices.toml")
            .replace(r#"rates.input = "2.00""#, "rates.input = 2.00");
        let err = Prices::parse(&file)
            .err()
            .expect("a float price is refused");
        assert!(format!("{err:#}").contains("expected a string"), "{err:#}");
    }

    #[test]
    fn openai_cost_counts_cached_and_written_input_at_their_rates() {
        // 1M prompt tokens: 400,000 cached, 100,000 written, 500,000 neither.
        // $1.00 + $0.20 + $0.25 for input, and 50,000 output tokens at $8:
        // $0.40. $1.85 in all.
        assert_eq!(
            openai("test-gpt", 1_000_000, 400_000, 100_000, 50_000),
            1_850_000
        );
        // Every id in a row has its prices.
        assert_eq!(
            openai("test-gpt-2026-01-01", 1_000_000, 400_000, 100_000, 50_000),
            1_850_000
        );
        // More cached and written than prompt tokens cannot be priced.
        let tokens = OpenAiTokens {
            prompt: 10,
            cached: 6,
            written: 5,
            completion: 0,
        };
        assert_eq!(
            fixture().openai_cost(&["test-gpt"], &tokens),
            Err(NoCost::ImpossibleCounts)
        );
    }

    #[test]
    fn openai_long_context_rates_apply_only_above_the_threshold() {
        // The fixture's long-context model has GPT-6.x's 272,000 threshold.
        // The shipped rows stay out of tests, so a price change never breaks
        // one. 1,000 output tokens: $4 per million at the base rate, $6 above.
        assert_eq!(
            openai("test-gpt-long", 272_000, 0, 0, 1_000),
            272_000 + 4_000
        );
        assert_eq!(
            openai("test-gpt-long", 272_001, 0, 0, 1_000),
            544_002 + 6_000
        );
        // The cached and written categories move too: none uncached,
        // 200,000 at $0.50 and 72,001 at $2.50 make $0.2800025, rounded once.
        assert_eq!(
            openai("test-gpt-long", 272_001, 200_000, 72_001, 0),
            280_003
        );
        // A model without long-context prices keeps its rates.
        assert_eq!(openai("test-gpt", 1_000_000, 0, 0, 0), 2_000_000);
    }

    #[test]
    fn anthropic_cost_counts_cache_reads_and_5m_and_1h_writes() {
        let tokens = AnthropicTokens {
            input: 100,
            cache_read: 200_000,
            write_5m: 10_000,
            write_1h: 20_000,
            output: 1_000,
        };
        // $0.0003 + $0.06 + $0.0375 + $0.12 + $0.015 = $0.2328.
        assert_eq!(anthropic("test-claude", tokens), 232_800);
    }

    #[test]
    fn anthropic_prompt_over_the_threshold_uses_the_higher_tier() {
        // The fixture's tiered model has Haiku 5.5's shape; the shipped row
        // stays out of tests, so a price change never breaks one. The prompt
        // counts input, cache reads and both kinds of cache writes.
        let at_threshold = AnthropicTokens {
            input: 40_000,
            cache_read: 30_000,
            write_5m: 20_000,
            write_1h: 10_000,
            output: 1_000,
        };
        // $0.04 + $0.003 + $0.025 + $0.02, and $0.005 of output.
        assert_eq!(anthropic("test-claude-tiered", at_threshold), 93_000);
        let over = AnthropicTokens {
            input: 40_001,
            ..at_threshold
        };
        // Every category at the higher tier: twice the base prices.
        assert_eq!(anthropic("test-claude-tiered", over), 186_002);
    }

    #[test]
    fn cost_rounds_half_up_once_per_request() {
        // Half a micro-dollar rounds up.
        assert_eq!(openai("test-gpt-round", 1, 0, 0, 0), 1);
        // Just under half rounds down.
        assert_eq!(openai("test-gpt-round", 0, 0, 0, 1), 0);
        // Two halves make one micro-dollar, not two: one rounding per request.
        assert_eq!(openai("test-gpt-round", 2, 1, 0, 0), 1);
        // Three halves round to two, not three.
        assert_eq!(openai("test-gpt-round", 3, 1, 1, 0), 2);
    }

    #[test]
    fn unknown_model_has_no_cost() {
        let prices = fixture();
        assert_eq!(
            prices.openai_cost(&["gpt-unknown"], &OpenAiTokens::default()),
            Err(NoCost::UnknownModel)
        );
        assert_eq!(
            prices.anthropic_cost(&["claude-unknown"], &AnthropicTokens::default()),
            Err(NoCost::UnknownModel)
        );
        // Ids are matched exactly, provider by provider.
        assert_eq!(
            prices.openai_cost(&["TEST-GPT"], &OpenAiTokens::default()),
            Err(NoCost::UnknownModel)
        );
        assert_eq!(
            prices.anthropic_cost(&["test-gpt"], &AnthropicTokens::default()),
            Err(NoCost::UnknownModel)
        );
    }

    #[test]
    fn lookup_tries_the_replys_model_then_the_requests() {
        let prices = fixture();
        let micro_usd = |cost: Result<Cost<'_>, NoCost>| cost.map(|cost| cost.micro_usd);
        // 100,000 input tokens: $0.20 on test-gpt, $0.10 on test-gpt-long.
        let tokens = OpenAiTokens {
            prompt: 100_000,
            ..OpenAiTokens::default()
        };
        // A dated id the table does not list falls back to the request's model.
        assert_eq!(
            micro_usd(prices.openai_cost(&["test-gpt-2099-01-01", "test-gpt"], &tokens)),
            Ok(200_000)
        );
        // When both are listed, the reply's model decides.
        assert_eq!(
            micro_usd(prices.openai_cost(&["test-gpt-long", "test-gpt"], &tokens)),
            Ok(100_000)
        );
        assert_eq!(
            prices.openai_cost(&["gpt-unknown", "gpt-unknown-2"], &tokens),
            Err(NoCost::UnknownModel)
        );
        assert_eq!(prices.openai_cost(&[], &tokens), Err(NoCost::UnknownModel));
        // 200,000 input tokens: $0.60 on test-claude, $0.40 on the tiered
        // model, past its threshold.
        let tokens = AnthropicTokens {
            input: 200_000,
            ..AnthropicTokens::default()
        };
        assert_eq!(
            micro_usd(prices.anthropic_cost(&["claude-unknown-dated", "test-claude"], &tokens)),
            Ok(600_000)
        );
        assert_eq!(
            micro_usd(prices.anthropic_cost(&["test-claude-tiered", "test-claude"], &tokens)),
            Ok(400_000)
        );
    }

    #[test]
    fn each_cost_carries_its_providers_price_date() {
        let prices = fixture();
        let openai = prices
            .openai_cost(&["test-gpt"], &OpenAiTokens::default())
            .expect("a priced model");
        let anthropic = prices
            .anthropic_cost(&["test-claude"], &AnthropicTokens::default())
            .expect("a priced model");
        assert_eq!(openai.as_of, "2026-01-01");
        assert_eq!(anthropic.as_of, "2026-01-02");
    }

    #[test]
    fn shipped_price_table_loads_is_dated_and_has_no_duplicate_ids() {
        // Loading checks the dates and refuses a repeated id.
        let prices = Prices::parse(include_str!("../../config/prices.toml"))
            .expect("the shipped price table loads");
        assert!(is_date(&prices.openai.as_of) && is_date(&prices.anthropic.as_of));
        // The demo's models are priced.
        assert!(prices.openai.models.contains_key("gpt-6-luna"));
        assert!(prices.anthropic.models.contains_key("claude-haiku-5-5"));
    }

    #[test]
    fn a_table_with_a_repeated_id_or_a_bad_date_is_refused() {
        let fixture = include_str!("../../tests/fixtures/prices.toml");
        let repeated = fixture.replace(r#"ids = ["test-gpt-long"]"#, r#"ids = ["test-gpt"]"#);
        let err = Prices::parse(&repeated)
            .err()
            .expect("a repeated id is refused");
        assert!(
            err.to_string().contains("test-gpt is listed twice"),
            "{err}"
        );
        for date in [
            "2026-02-30",
            "2026-13-01",
            "2026-1-01",
            "26-01-01",
            "2026-01-01T00",
        ] {
            let dated = fixture.replace(r#"as_of = "2026-01-01""#, &format!("as_of = {date:?}"));
            let err = Prices::parse(&dated).err().expect("a bad date is refused");
            assert!(err.to_string().contains("openai.as_of"), "{date}: {err}");
        }
        // A misspelt optional key would leave a model without its higher
        // prices; it is refused instead.
        let misspelt = fixture.replace(
            r#"ids = ["test-gpt", "test-gpt-2026-01-01"]"#,
            "ids = [\"test-gpt\", \"test-gpt-2026-01-01\"]\nlong_contxt.above_prompt_tokens = 272_000",
        );
        let err = Prices::parse(&misspelt)
            .err()
            .expect("an unknown key is refused");
        assert!(
            format!("{err:#}").contains("unknown field `long_contxt`"),
            "{err:#}"
        );
    }

    #[test]
    fn loading_names_the_file_and_the_problem() {
        let err = Prices::load(Path::new("no/such/prices.toml"))
            .err()
            .expect("a missing file is refused");
        let message = format!("{err:#}");
        assert!(
            message.contains("could not read the price table no/such/prices.toml"),
            "{message}"
        );
        // A TOML file that is not a price table: the crate's own manifest,
        // by absolute path. A relative one would race: figment's Jail moves
        // the whole process into a temp directory while a config test runs.
        let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        let err = Prices::load(&manifest)
            .err()
            .expect("a manifest is not a price table");
        let message = format!("{err:#}");
        assert!(
            message.contains(&format!(
                "the price table {} is not valid",
                manifest.display()
            )),
            "{message}"
        );
        // toml names the first unknown key in sorted order, and the two the
        // file must hold.
        assert!(
            message.contains("unknown field")
                && message.contains("expected `openai` or `anthropic`"),
            "{message}"
        );
    }
}
