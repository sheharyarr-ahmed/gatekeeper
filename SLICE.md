# Slice: S0, the skeleton you can curl

**Opened:** 2026-12-01 · **Status:** active · Deleted the day S0 ships.

## Goal

A Rust gateway that starts, reports its health, and passes one non-streaming request through to a mock upstream, with the checks, CI and local stack in place, so every later slice only adds behaviour.

## Output we want

- **Type:** feature + scaffolding.
- **What I will see working:**
  1. `docker compose -f deploy/docker-compose.yml up -d` brings up Postgres and Redis.
  2. `cargo run` starts the gateway on 8088.
  3. `curl localhost:8088/healthz` returns ok; `curl localhost:8088/readyz` returns ok only when Postgres and Redis answer.
  4. A non-streaming POST to `/openai/v1/chat/completions` returns the mock upstream's JSON through the gateway (an integration test with wiremock proves it).
- **Done when:** `make check` is green locally and in GitHub Actions, and the four steps above work.

## Files

`Cargo.toml`, `Makefile`, `.env.example`, `.gitignore` (covers `target/`, `.env`, `.runs/`, `.claude/settings.local.json`), `src/` (main, config, error, routes, upstream/openai), `tests/`, `deploy/docker-compose.yml`, `.github/workflows/ci.yml`, `README.md` (a stub), `LICENSE` (MIT). `.claude/settings.local.json` already exists from setup and is never committed (O9).

## Not in S0

Streaming, Anthropic, API keys, rate limits, cache, failover, metrics, the Python twin.

## Verification

`make check`; the four steps above run with Sheharyar; the review pass on the full diff.
