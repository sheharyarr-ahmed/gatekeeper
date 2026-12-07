.PHONY: check

# The compose Postgres. A lane with its own database overrides it.
DATABASE_URL ?= postgres://gatekeeper:gatekeeper@127.0.0.1:5432/gatekeeper
# Every recipe gets it through the environment, so no recipe line holds the
# URL and make never echoes it (O17).
export DATABASE_URL

# The battery: the only thing that says PASS. Clippy and the tests compile
# the queries against the committed .sqlx/ data, even when DATABASE_URL is
# set. The last two steps bring the database up to date and check that .sqlx/
# still matches the code and the schema; they need sqlx-cli 0.9.1.
check:
	cargo fmt --check
	SQLX_OFFLINE=true cargo clippy --all-targets --locked -- -D warnings
	SQLX_OFFLINE=true cargo test --locked
	cargo sqlx migrate run
	cargo sqlx prepare --check -- --all-targets --locked
