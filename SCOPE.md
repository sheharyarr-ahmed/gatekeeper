# SCOPE.md: Gatekeeper

> What this is and is not. Changes only when scope genuinely changes, not when a task is hard. Last amended: 2026-12-01.

## In scope (v1)

A Rust gateway in front of the OpenAI and Anthropic APIs, with:
1. Native passthrough routes per provider, streaming and non-streaming.
2. Usage and cost per request, stored in Postgres.
3. Per-team API keys and rate limits.
4. Exact-match cache for non-streaming requests.
5. Retries and failover before the first byte.
6. Prometheus metrics, tracing, a Grafana dashboard, graceful shutdown.
7. A Python twin of the core path, a diff harness and a published benchmark.
8. A README, design notes and a demo recording.

Slices S0 to S7, in the vault's Gatekeeper Slice Plan note.

## Not building

| Not doing | Why |
|---|---|
| Cross-provider translation (one route that fails over from OpenAI to Anthropic) | the two streaming formats differ; queued after S7 |
| Semantic cache | needs embeddings and tuning; exact match proves the pattern |
| A custom web dashboard | Grafana covers it; Relay (Go) gets the React dashboard |
| Multi-region deployment, Kubernetes | a portfolio project, not a hosted product |
| Billing or invoices | cost is tracked, not charged |
| Calling real providers in tests | tests must be free and repeatable |
| Providers beyond OpenAI and Anthropic | two prove the design |

## Queue (ideas, not in the current slice)

- Cross-provider translation and failover.
- Semantic cache.
- A live deployed demo.
- Log each upstream's host (no credentials, no path) when the gateway starts, so a run aimed at the real providers by mistake shows at once. It happened in S0's review and in S1's demo. The log-content rule has to allow it first.
- Keep `make check` from echoing `DATABASE_URL`: it prints the password, today only the public compose one.
- Build the sqlx queries offline by default (`SQLX_OFFLINE` in `.cargo/config.toml`). With `DATABASE_URL` set, `query!` checks against that database, so a fresh, unmigrated one fails to compile.
