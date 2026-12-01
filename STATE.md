# STATE.md

> The part above the line is overwritten every session and stays under 40 lines. History lives in commit messages and each run's REPORT. Last updated: 2026-12-01.

## Where things are

- S0 open: the skeleton. Nothing built yet.
- Repo: `~/Documents/gatekeeper`, branch `main`.
- Battery: `make check`, no results yet.

## Next task

S0, from SLICE.md.

## Blockers

None.

---

## Local stack

- Postgres and Redis: `docker compose -f deploy/docker-compose.yml up -d`.
- Gateway: `cargo run`, port 8088.

## Standing facts

- One author. Planning notes in the Obsidian vault, `RUST AND GO/Gatekeeper (Rust)/`.
