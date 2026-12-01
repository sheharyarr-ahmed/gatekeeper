.PHONY: check

# The battery: the only thing that says PASS.
check:
	cargo fmt --check
	cargo clippy --all-targets --locked -- -D warnings
	cargo test --locked
