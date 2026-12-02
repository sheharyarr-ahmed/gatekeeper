# Slice: S1, streaming and cost

**Opened:** 2026-12-02 · **Status:** active · Deleted the day S1 ships.

## Goal

Both provider routes stream: each event reaches the client as the upstream sends it, while a copy is read for usage. Every request sent upstream writes one `usage_events` row with the provider's token counts and an integer micro-dollar cost from a dated price table.

## Output we want

- **Type:** feature + contract change (the Anthropic route, the 403 and 415 errors, `streaming_not_supported` removed).
- **What I will see working:**
  1. `curl -N` with `"stream": true` to `/openai/v1/chat/completions`, with the gateway pointed at the local mock on port 9000, prints one event per second as the mock sends them.
  2. The same on `/anthropic/v1/messages`, once, in Sheharyar's manual smoke against real Anthropic: the cheapest model, `max_tokens` ≤ 64, after the $5 limit is set in the console (O5).
  3. One `usage_events` row per request, read with psql through `docker compose exec`.
  4. A `text/plain` POST and a POST with a foreign `Host` each get Gatekeeper's error envelope, and the mock logs no call.
- **Done when:**
  - a test per route proves the first event reaches the client before a slow upstream finishes;
  - a row's tokens equal the provider's usage fields;
  - cost is integer micro-dollars from the dated table, with a test per provider;
  - `make check` is green locally and in CI, including `cargo sqlx prepare --check`;
  - the four steps above are seen with Sheharyar.

## Files

`Cargo.toml`, `Cargo.lock`, `Makefile`, `.env.example`, `.github/workflows/ci.yml`, `README.md`, `config/prices.toml`, `migrations/`, `.sqlx/`, `examples/mock_upstream.rs`, `src/` (lib, main, config, error, telemetry, stream, routes/guard, routes/anthropic, upstream/anthropic, usage/), `tests/api/` (helpers, guard, openai, anthropic, usage, errors), `tests/fixtures/prices.toml`. Never `.claude/`.

## Not in S1

Team keys and rate limits (S2), the cache (S3), retries and failover (S4), metrics, traces and graceful shutdown (S5), cross-provider translation. Price modifiers (fast mode, priority and flex tiers, US-only inference, tool fees) and an allowed-hosts setting for a deployed setup. Any live OpenAI call: that route is tested against mocks only (O5).

## Verification

`make check` after every commit; the gated first-event test on each route; the four steps above with Sheharyar; the review pass on the diff since `1153228`. The plan, with every decision and its rejected alternative: vault `Runs/S1 PLAN.md`.
