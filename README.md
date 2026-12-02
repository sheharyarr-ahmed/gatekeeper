# Gatekeeper

A gateway in front of the OpenAI and Anthropic APIs, written in Rust.

Early work: this is S1. Gatekeeper forwards one route per provider, streams
replies event by event, and records each request's tokens and cost in
Postgres. Per-team keys, rate limits, caching and failover land in later
slices. Until per-team keys exist, anyone who can reach the gateway spends the
server's provider keys, so by default it listens on loopback only.

## Routes

- `POST /openai/v1/chat/completions` goes to OpenAI's Chat Completions API
  with the server's OpenAI key.
- `POST /anthropic/v1/messages` goes to Anthropic's Messages API with the
  server's Anthropic key. The client's `anthropic-version` and
  `anthropic-beta` headers go along as sent; no default version is added.
- `GET /healthz` and `GET /readyz`.

A reply with `"stream": true` is forwarded event by event, each event as soon
as it is complete. On the OpenAI route Gatekeeper asks for the final usage
chunk (`stream_options.include_usage`) and drops that chunk again if the
client did not ask for it.

The OpenAI route is tested only against mocks.

## Usage and cost

Every request Gatekeeper sends upstream writes one row to `usage_events`: the
provider, the model, whether the reply streamed, the status the client got,
how the exchange ended, the provider's token counts (input, output, cache
reads, cache writes), the latency, the time to first output, and the cost.
Requests Gatekeeper refuses itself write no row. Rows are written off the
response path once the response ends: if Postgres is down, replies still
stream, and a row that cannot be written is dropped with a warning.

The cost is in integer micro-dollars (millionths of a dollar, rounded half-up)
from the dated price table in `config/prices.toml`, and each row keeps the
table's date. A price change is a config change: update the rates, `as_of`
and `source` together. When the price is uncertain the cost is NULL and the
tokens are kept: a model the table lacks, an exchange that did not complete,
a reply missing its input or output count, an OpenAI service tier other than
`default`, or Anthropic's priority tier, fast mode, US-only inference or web
search.

## Run it locally

Needs Rust 1.100.1 and Docker.

1. Start Postgres and Redis: `docker compose -f deploy/docker-compose.yml up -d --wait`
2. Start the gateway on 127.0.0.1:8088: `cargo run`. It creates its tables
   itself once Postgres answers.
3. Check it: `curl localhost:8088/healthz` and `curl localhost:8088/readyz`

Settings come from the environment, or from a `.env` file if there is one.
`.env.example` lists each one with its default; the defaults match the compose
file, so no `.env` is needed. Provider keys never go in `.env` or any other
file: export them in the shell that runs the gateway.

### Watch a stream without a provider key

`examples/mock_upstream.rs` stands in for both providers on 127.0.0.1:9000 and
sends one event per second. It never calls a real provider, so the gateway
needs only fake keys. Each command runs in its own terminal:

1. `cargo run --example mock_upstream`
2. `GATEKEEPER_OPENAI_BASE_URL=http://127.0.0.1:9000 GATEKEEPER_ANTHROPIC_BASE_URL=http://127.0.0.1:9000 GATEKEEPER_OPENAI_API_KEY=mock GATEKEEPER_ANTHROPIC_API_KEY=mock cargo run`
3. `curl -N localhost:8088/openai/v1/chat/completions -H 'content-type: application/json' -d '{"model":"gpt-6-luna","stream":true,"messages":[{"role":"user","content":"Say hello"}]}'`

The chunks print one per second. Then the request's row:
`docker compose -f deploy/docker-compose.yml exec postgres psql -U gatekeeper -d gatekeeper -c "SELECT provider, model, input_tokens, output_tokens, cost_micro_usd, ttft_ms, outcome FROM usage_events ORDER BY id DESC LIMIT 1"`

## Checks

`make check` runs rustfmt, clippy (warnings are errors) and the tests, then
applies the migrations and runs sqlx's `prepare --check`, which fails when the
committed `.sqlx/` query data no longer matches the code or the schema. It
needs the stack from step 1 and sqlx-cli 0.9.1:
`cargo install sqlx-cli --version 0.9.1 --locked --no-default-features --features postgres`.
After changing a `query!` or a migration, regenerate `.sqlx/` and commit it:
`DATABASE_URL=postgres://gatekeeper:gatekeeper@127.0.0.1:5432/gatekeeper cargo sqlx prepare -- --all-targets`.

The tests never call a real provider: their upstreams are wiremock servers or
a scripted local TCP server. CI runs the same `make check` on every push to
main and on every pull request.

## License

MIT. See [LICENSE](LICENSE).
