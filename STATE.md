# STATE.md

> The part above the line is overwritten every session and stays under 40 lines. History lives in commit messages and each run's REPORT. Last updated: 2026-12-03.

## Where things are

- S1 shipped 2026-12-03, on top of S0's skeleton:
  - `POST /openai/v1/chat/completions` and `POST /anthropic/v1/messages` stream event by event. The OpenAI route is tested against mocks only; the Anthropic route also passed one real smoke (O5).
  - Both routes take only JSON and only a local Host (O13).
  - Every request sent upstream writes one `usage_events` row with the provider's token counts and an integer micro-dollar cost from `config/prices.toml`, dated 2026-12-02.
  - Reports: vault `Runs/S0 REPORT.md` and `Runs/S1 REPORT.md`.
- Repo: `~/Documents/gatekeeper`, branch `main`, public at github.com/sheharyarr-ahmed/gatekeeper.
- Battery: `make check` is green locally and in CI (run 46957807573, `49f425d`), 162 tests. The tests need the stack up; `make check` also needs sqlx-cli 0.9.1.

## Next task

S2, keys and limits, in a new session. The orchestrator (Tab 2) writes the S2 session prompt, and S2's SLICE.md is written at S2's start. Carry into S2:
- `usage_events` already has `team_id` and `key_id` columns, empty until S2 fills them.
- The Host and JSON guard was the stopgap until keys (O13). S2's plan decides whether it stays once a key is required.
- A new `query!` needs its migration run and then `cargo sqlx prepare -- --all-targets`, or `make check` stops at `prepare --check`. While `DATABASE_URL` is set, in the shell or `.env`, the macros build against that database instead of `.sqlx/`.
- Every run of the binary that is not the smoke points both upstreams at a local address (O14). S1's demo slipped once (row 227), so a hand-off that starts the gateway puts one setting per line and prints the running gateway's base URLs before the first request.
- SCOPE.md's queue gained three items from the S1 review. The S2 prompt decides whether any of them join S2.

## Blockers

None.

---

## Local stack

- Postgres and Redis: `docker compose -f deploy/docker-compose.yml up -d`.
- Gateway: `cargo run`, port 8088.
- Demo mock for both providers: `cargo run --example mock_upstream`, port 9000. The README walks through it.

## Standing facts

- One author. Planning notes in the Obsidian vault, `RUST AND GO/Gatekeeper (Rust)/`.
