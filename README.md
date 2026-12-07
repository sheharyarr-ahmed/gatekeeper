# Gatekeeper

A gateway in front of the OpenAI and Anthropic APIs, written in Rust.

Early work: this is S2. Gatekeeper forwards one route per provider, streams
replies event by event, and records each request's tokens and cost in
Postgres. Every provider request carries a Gatekeeper key that belongs to a
team, and each key has a rate limit. Caching and failover land in later
slices. By default it listens on loopback only: the provider routes accept
only a loopback `Host`, and the allowed-hosts setting a deployed gateway
needs is not built yet.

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

Each provider request needs a Gatekeeper key in exactly one header,
`Authorization: Bearer <key>` or `x-api-key: <key>`. Neither header ever
reaches the provider. Gatekeeper checks the key, then its rate limit, before
it reads the body, and answers with its own errors:

| Status | `type` | When |
|---|---|---|
| 401 | `missing_api_key` | no key header |
| 401 | `invalid_api_key` | a malformed, unknown or revoked key, both headers, or one header twice |
| 429 | `rate_limited` | the key is over its limit; `Retry-After` gives the wait in whole seconds |
| 503 | `key_check_unavailable` | Postgres did not answer the key lookup within 2 s |
| 503 | `rate_limit_unavailable` | Redis did not answer the limit check within 2 s |

## Keys and limits

A key is `gk_` and 43 letters and digits. Gatekeeper stores only its SHA-256:
a key is shown once, when it is made. The same binary manages teams and keys
in the database at `DATABASE_URL`:

- `cargo run -q -- teams create <name>` makes a team and prints its id.
- `cargo run -q -- teams list` prints each team with its active keys.
- `cargo run -q -- keys create --team <name> [--per-minute N] [--burst B]`
  makes a key and prints it alone on stdout. It refuses to print to a
  terminal unless `--show` is given, so capture it instead:
  `GK_KEY=$(cargo run -q -- keys create --team acme)`.
- `cargo run -q -- keys list [--team <name>]` prints each key's id, team,
  display prefix (its first 8 characters), limits, when it was made, and
  whether it is active. Never the key or its hash.
- `cargo run -q -- keys revoke <key-id>` revokes a key from its next request.

Each key's limit is a token bucket in Redis: the key can send `burst`
requests at once, and the bucket refills at `per-minute`. A key without its
own limit gets the defaults, `GATEKEEPER_RATE_LIMIT_PER_MINUTE` and
`GATEKEEPER_RATE_LIMIT_BURST`: 60 a minute, 10 at once. Every request that
passes the key check takes a token, even one refused afterwards for its body.
If Redis is down, the provider routes answer 503: the limit fails closed.

## Usage and cost

Every request Gatekeeper sends upstream writes one row to `usage_events`: the
team and key, the provider, the model, whether the reply streamed, the status the client got,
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
needs only fake provider keys. Steps 1 and 2 each run in their own terminal,
steps 3 and 4 in a third:

1. `cargo run --example mock_upstream`
2. The gateway, pointed at the mock:

   ```
   GATEKEEPER_OPENAI_BASE_URL=http://127.0.0.1:9000 \
   GATEKEEPER_ANTHROPIC_BASE_URL=http://127.0.0.1:9000 \
   GATEKEEPER_OPENAI_API_KEY=mock \
   GATEKEEPER_ANTHROPIC_API_KEY=mock \
   cargo run
   ```

3. A team, and a key that goes into a shell variable instead of onto the
   screen. The last line prints 46:

   ```
   cargo run -q -- teams create acme
   GK_KEY=$(cargo run -q -- keys create --team acme --per-minute 6 --burst 3)
   echo "captured ${#GK_KEY} characters"
   ```

4. `curl -N localhost:8088/openai/v1/chat/completions -H "Authorization: Bearer $GK_KEY" -H 'content-type: application/json' -d '{"model":"gpt-6-luna","stream":true,"messages":[{"role":"user","content":"Say hello"}]}'`

The chunks print one per second. Without the `Authorization` header the same
request gets 401 `missing_api_key`, and the mock sees no call. Then the
request's row:
`docker compose -f deploy/docker-compose.yml exec postgres psql -U gatekeeper -d gatekeeper -c "SELECT team_id, key_id, provider, model, input_tokens, output_tokens, cost_micro_usd, ttft_ms, outcome FROM usage_events ORDER BY id DESC LIMIT 1"`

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
