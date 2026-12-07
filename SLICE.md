# Slice: S2, team keys and rate limits

**Opened:** 2026-12-06 · **Status:** active · Deleted the day S2 ships.

## Goal

Every request to a provider route carries a Gatekeeper key that belongs to a team. A request without a valid key gets 401, a key past its limit gets 429 with `Retry-After`, and each usage row names its team and key. Keys are created, listed and revoked with a CLI and stored as SHA-256 hashes only.

## Output we want

- **Type:** feature + contract change (a key on every provider request; new 401, 429 and 503 answers; a CLI).
- **What I will see working,** against the local mock only (O16):
  1. The CLI creates a team and a key. The key is shown at most once, and it goes into a shell variable without landing in the chat, a file or the shell history.
  2. `curl -N` with the key streams from the mock as in S1. The same request with no key, and with a made-up key, each get Gatekeeper's 401, and the mock logs no call.
  3. A burst past the key's limit: the first requests pass, the rest get 429 with `Retry-After`, and a request after that wait passes.
  4. The key revoked with the CLI: the next request gets 401.
  5. psql through `docker compose exec`: the rows from steps 2 and 3 carry `team_id` and `key_id`, and refused requests have no row.
  6. At startup the gateway's log names each upstream's scheme, host and port (O17).
- **Done when:**
  - keys are stored as SHA-256 only, and no test, log line, error body or row holds a full key;
  - a test captures the logs of an accepted, a refused and a revoked request and finds neither the key nor its hash, with a control half that shows the capture works;
  - the limit is atomic under concurrent requests: a test fires many at once and exactly the limit pass;
  - revoked and unknown keys fail, with a test each;
  - every 401 and 429 on a provider route is decided before the body is read and never reaches an upstream;
  - `make check` is green locally and in CI, and no longer echoes `DATABASE_URL` (O17);
  - the six steps above are seen with Sheharyar.

## Files

`Cargo.toml`, `Cargo.lock`, `Makefile`, `.env.example`, `README.md`, `CLAUDE.md` (Rule 1, the log rule), `SCOPE.md` (only the two queue items that join S2 come out), `STATE.md`, `migrations/`, `.sqlx/`, `src/` (main, lib, config, error, cli, keys, auth, ratelimit, routes/, upstream/, usage/), `tests/api/` (helpers, keys, cli, auth, limits, logs, and the S1 files the key requirement touches). `.github/workflows/ci.yml` only if CI needs it. Never `.claude/`.

## Not in S2

The cache (S3), retries and failover (S4), metrics, traces and graceful shutdown (S5), cross-provider translation (after S7), a web UI for keys (P8), per-team spend budgets, limits on LLM tokens or concurrent streams, key rotation beyond revoke and create, building sqlx queries offline by default (S3), an allowed-hosts setting for a deployed gateway. No real provider call (O16).

## Verification

`make check` after every commit; the concurrency test passes exactly the limit; the log test finds no key and no hash; the six steps above with Sheharyar; the review pass on the diff since `ec63c0b`. The plan, with every decision and its rejected alternative: vault `Runs/S2 PLAN.md`.
