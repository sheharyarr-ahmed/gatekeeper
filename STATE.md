# STATE.md

> The part above the line is overwritten every session and stays under 40 lines. History lives in commit messages and each run's REPORT. Last updated: 2026-12-02.

## Where things are

- S0 shipped 2026-12-02:
  - `/healthz` and `/readyz`;
  - a non-streaming passthrough on `POST /openai/v1/chat/completions`, tested against wiremock only;
  - the local Postgres and Redis stack, `make check` and CI.
  - Report: vault `Runs/S0 REPORT.md`.
- Repo: `~/Documents/gatekeeper`, branch `main`, public at github.com/sheharyarr-ahmed/gatekeeper.
- Battery: `make check` is green locally and in CI (run 46848945265, `c32729a`), 33 tests. The tests need the stack up.

## Next task

S1, streaming and cost, in a new session. The orchestrator (Tab 2) writes the S1 session prompt, and S1's SLICE.md is written at S1's start. Carry into S1:
- Real smoke tests hit Anthropic only, after the $5 limit is set in the Anthropic console (O5). The prompt must say so.
- Decide streaming from the reply's `content-type`, as S0's guard does.
- Raise the 2 MiB body limit after checking both providers' limits.
- Until S2's keys, a browser page can reach 127.0.0.1:8088. Either guard the provider routes (require `application/json`, check `Host`) or keep a real key out while browsing.

## Blockers

None.

---

## Local stack

- Postgres and Redis: `docker compose -f deploy/docker-compose.yml up -d`.
- Gateway: `cargo run`, port 8088.

## Standing facts

- One author. Planning notes in the Obsidian vault, `RUST AND GO/Gatekeeper (Rust)/`.
