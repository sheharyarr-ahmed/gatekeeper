# CLAUDE.md: Gatekeeper

> Architecture of record and the session rules. Cap: 150 lines. Amend only on an architecture or convention change, or a change to how sessions run. Last amended: 2026-12-07.

## What this is

A Rust gateway in front of the OpenAI and Anthropic APIs: streaming passthrough, per-team API keys, rate limits, usage and cost tracking, exact-match cache, failover before the first byte, metrics and traces. A portfolio project; a Python twin in `twin/` is the reference the Rust is compared against.

## Where to look

- `STATE.md`: where things are, the next task, blockers. Read first.
- `SLICE.md`: the open slice, its output and done-when.
- `SCOPE.md`: what this is and is not.
- Planning notes (read-only unless a prompt says otherwise), in the Obsidian vault:
  `/Users/sherysmac/Documents/Obsidian Notes/Sheharyar's Notes/RUST AND GO/Gatekeeper (Rust)/`
  Architecture, Decisions (ids D1, P1, O1...), Slice Plan, Verification. Run plans and reports go in its `Runs/` folder.

## How a session works here

**Keep going** when the next step needs no decision from Sheharyar: the checks, a failing check the slice covers, a re-run, STATE.md. Put status notes in the same message as the next action. Do not stop to offer to continue.

**Stop and ask** (AskUserQuestion, concrete options, recommendation first) only when:
- something would change SCOPE.md, or a decision comes up that SCOPE.md and SLICE.md do not settle. Never pick a default.
- the work changes the public contract: a route, a request or response shape, an error code, a header clients rely on.
- the work touches cost calculation, how API keys are stored or checked, or how rate limits decide.
- the step is destructive or leaves this repo: deleting data, force pushing, pushing at all, deploying, calling a real provider API.
- a check fails for a reason you cannot explain.

**Never** change or weaken a test to make it pass. **Never** print a secret, not even to mask it. Mark anything you could not confirm, and say where you looked. An odd reading gets a cause before it is called noise. Beside every command handed to Sheharyar, say what it does and what it deletes or overwrites. A direct question gets a direct answer, no workflow.

**End every run with** plain-English bullets under six headings: What I did (including what this slice teaches about Rust), How it went, What went as expected, What didn't and how it was fixed, Steps for you, Blocked now. Then, short and precise: Blocked on me, Changed (commits with sha), Found, Not checked. Under Steps for you, name the Ghostty tab for every command, one command per block.

**Long runs:** keep the checklist in `.runs/<run>/TASKS.md` (git-ignored). Tick items as they finish. It is scratch, not a fifth document.

**A new session can start at any time:** for the next task, or when a session's context has grown long. It picks up from STATE.md, SLICE.md and the latest run REPORT, so keep those current before stopping.

**Before merging a lane:** review its diff against main. List only problems that would block the merge, each with file, line, why it is wrong, and how to show it fails.

## The four documents

- STATE.md opens with a part under 40 lines: where things are, next task, blockers. Overwritten each session. History goes in commit messages and the run's REPORT, never in STATE.md.
- SLICE.md: one page, one slice at a time, deleted the day the slice ships.
- SCOPE.md changes only on a real scope change. New ideas go to its queue, not the open slice.
- This file stays under 150 lines. It points at real files, it does not describe them.

## Rules that must not be broken

1. Provider keys and Gatekeeper keys never leave the server: never in a response (except the CLI's one-time print of a new key), a log line, an error body or a usage row. A client's Gatekeeper key never reaches an upstream.
2. Gatekeeper keys are stored as SHA-256 hashes only. The full key is shown once, at creation.
3. Failover and retries happen only before the first byte reaches the client.
4. Streams are forwarded event by event as each event completes, never held longer than one event.
5. Money is integer micro-dollars. Prices live in config with a date, never in code.
6. Tests never call real providers: upstreams are wiremock, a scripted local TCP server, or the demo mock. Every run of the binary that is not Sheharyar's smoke points every upstream at a local address, and a real key is never in `.env` (O14).
7. A log line may carry: method, the matched route, status, outcome, provider, token counts, timings, error kinds and SQLSTATE codes, a parse error's position, reasons from a fixed list, team and key ids, a dependency's name, the gateway's listen address, and an upstream's scheme, host and port. Never a body or any part of one (the model included), an event's data, a header value, a request's raw path or query, a key of either kind, a key's hash or display prefix, user info, or a full URL. A dependency's error goes in a log line only when it cannot carry any of these; otherwise only its kind (O17).

## Commands

- `make check`: fmt, clippy (warnings are errors), tests, then the migrations and sqlx's `prepare --check` (needs sqlx-cli 0.9.1). The only thing that says PASS. The tests need Postgres and Redis up (next line); CI starts the same compose file first.
- `docker compose -f deploy/docker-compose.yml up -d`: Postgres and Redis.
- `cargo run`: gateway on port 8088. Lanes use 8090, the twin 8000, the mock upstream 9000.
- `cargo run -q -- teams create <name>`, then `GK_KEY=$(cargo run -q -- keys create --team <name>)`: a key's one showing goes into an unexported shell variable, never onto a screen, into a file or into chat; check it with `${#GK_KEY}` (46). `keys list [--team <name>]` and `keys revoke <key-id>` never show a key. The CLI reads `DATABASE_URL` only.

## Sessions and worktrees

The conductor works in this folder on `main`. A lane works in `../gatekeeper-<tag>` on branch `worktree-<tag>`, with its own database `gatekeeper_<tag>` and Redis prefix (`GATEKEEPER_REDIS_PREFIX=<tag>:`). A lane never edits the four documents, `Cargo.toml`, `Cargo.lock` or the `Makefile`, never pushes and never merges. Lanes merge one at a time from this folder: review, `git merge --no-ff --no-edit`, `make check`, documents, push on Sheharyar's word.

## Conventions

- One crate. Modules: config, routes, auth, keys, cli, ratelimit, upstream, stream, cache, usage, metrics, telemetry, error.
- `thiserror` for errors inside the app, `anyhow` only at startup.
- No test's assertion message ever formats a key, not even a made-up one. Messages give lengths, or yes and no.
- Commits: one author, Sheharyar. No AI attribution in any commit message or PR body: no Co-Authored-By trailer, no "generated with/by" line, never naming an AI tool or model as author or helper. Provider and model names that describe the code (OpenAI, Anthropic, a model id in a fixture) are fine. Before every push, run `git log --format=%B <range> | grep -inE 'co-authored-by|generated (with|by)|claude code'`, fix any hit, and read each message. (Decision O2, scope clarified 2026-12-01.)
- Vault access and attribution-off live in `.claude/settings.local.json`: personal, git-ignored, never committed. There is no committed `.claude/settings.json`. (O9)
- License: MIT, public repo under `sheharyarr-ahmed` (O1, O3).

## Decisions and why

See the vault's Gatekeeper Decisions note. Copy a decision here only when it becomes a convention every session must follow.
