//! Integration tests: the real router, served on a random local port.
//! One test binary (this file plus its modules), so Cargo links once.

mod anthropic;
mod auth;
mod cli;
mod errors;
mod guard;
mod health;
mod helpers;
mod keys;
mod limits;
mod logs;
mod openai;
mod usage;
