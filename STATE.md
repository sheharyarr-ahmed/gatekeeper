# STATE.md

> The part above the line is overwritten every session and stays under 40 lines. History lives in commit messages and each run's REPORT. Last updated: 2026-12-08.

## Where things are

- S2 shipped 2026-12-08, on top of S1's streaming and cost:
  - Every provider request needs a Gatekeeper key, as `Authorization: Bearer` or `x-api-key`, checked before the body is read. Without a valid one: 401 `missing_api_key` or `invalid_api_key`; 503 `key_check_unavailable` past 2 s. Keys are stored as SHA-256 only and shown once.
  - Teams and keys come from the CLI: `teams create|list`, `keys create|list|revoke`.
  - Each key has a rate limit, checked by one Redis script: 429 `rate_limited` with `Retry-After`, or 503 `rate_limit_unavailable` past 2 s. The default is 60 a minute, 10 at once.
  - Usage rows name their team and key. Refused requests write none.
  - Reports: vault `Runs/S0`, `S1` and `S2 REPORT.md`.
- Repo: `~/Documents/gatekeeper`, branch `main`, public at github.com/sheharyarr-ahmed/gatekeeper.
- Battery: `make check` is green locally and in CI (run 48025379039, `16ac532`), 222 tests. The tests need the stack up; `make check` also needs sqlx-cli 0.9.1.

## Next task

S3, the exact-match cache, in a new session; the Python twin's lane starts with it (Slice Plan). The orchestrator writes the S3 session prompt, and S3's SLICE.md is written at S3's start. Carry into S3:
- A provider route checks Host, content-type, key, then limit, all before the body is read. S3's plan decides where a cache lookup goes in that order, and whether a cached reply takes a token and writes a usage row.
- A lane sets its own `GATEKEEPER_REDIS_PREFIX` as well as its own database (CLAUDE.md).
- The integration tests take 8 to 17 s, mostly sqlx's SCRAM login in a debug build. The S2 REPORT's ideas for SCOPE's queue include building the hashing crates optimized in test builds.
- On this Mac the key check and the limit add about 1.25 ms at the median, mostly Docker Desktop round trips and sqlx's ping before each acquire (S2 REPORT). S6 measures and decides.
- Every run of the binary that is not the smoke points both upstreams at a local address (O14). Hand-offs put one setting per line, check the running gateway's base URLs, and name each tab by its position, title and ⌘ shortcut.

## Blockers

None.

---

## Local stack

- Postgres and Redis: `docker compose -f deploy/docker-compose.yml up -d`.
- Gateway: `cargo run`, port 8088.
- Demo mock for both providers: `cargo run --example mock_upstream`, port 9000. The README walks through it.
- Teams and keys: `cargo run -q -- teams create <name>`, then `GK_KEY=$(cargo run -q -- keys create --team <name>)`, which keeps the key off the screen.

## Standing facts

- One author. Planning notes in the Obsidian vault, `RUST AND GO/Gatekeeper (Rust)/`.
