//! Calls to the providers: one HTTP client, one connection pool, for all of them.

pub(crate) mod openai;

use std::time::Duration;

/// Connect timeout for every upstream; the official OpenAI and Anthropic
/// Python SDKs use the same 5 s.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn http_client(timeout: Duration) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        // The whole exchange, from connecting to the last byte of the reply.
        .timeout(timeout)
        // A gateway hands the provider's redirect back; it does not follow it.
        .redirect(reqwest::redirect::Policy::none())
        // Proxy variables in the environment are ignored, so where requests
        // (and the provider key) go never depends on the machine.
        .no_proxy()
        .build()
}
