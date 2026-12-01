# Gatekeeper

A gateway in front of the OpenAI and Anthropic APIs, written in Rust.

Early work: this is S0, the skeleton. It serves `/healthz`, `/readyz` and a
non-streaming passthrough for `POST /openai/v1/chat/completions`. More of the
gateway lands slice by slice.

## Run it locally

Needs Rust 1.100.1 and Docker.

1. Start Postgres and Redis: `docker compose -f deploy/docker-compose.yml up -d --wait`
2. Start the gateway on 127.0.0.1:8088: `cargo run`
3. Check it: `curl localhost:8088/healthz` and `curl localhost:8088/readyz`

Settings come from the environment. `.env.example` lists each one with its
default; the defaults match the compose file, so no `.env` is needed.

## Checks

`make check` runs rustfmt, clippy (warnings are errors) and the tests. The tests
need the stack from step 1. CI runs the same `make check` on every push to main
and on every pull request.

## License

MIT. See [LICENSE](LICENSE).
