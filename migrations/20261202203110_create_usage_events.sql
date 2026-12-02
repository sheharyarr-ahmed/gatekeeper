-- One row per request Gatekeeper sends to a provider, 502 and 504 included.
-- Requests Gatekeeper refuses itself (400, 403, 404, 405, 413, 415, and 503
-- provider_not_configured) never reach a provider and get no row.
CREATE TABLE usage_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Teams and keys arrive in S2, without a foreign key until then. UUID is
    -- a guess at their id type; every value is NULL until S2, so it can still
    -- change.
    team_id UUID NULL,
    key_id UUID NULL,
    provider TEXT NOT NULL CHECK (provider IN ('openai', 'anthropic')),
    -- The model the reply names, or the request's when the reply names none.
    model TEXT NULL,
    -- The provider's id for the reply (chatcmpl-..., msg_...).
    response_id TEXT NULL,
    -- The upstream answered with an event stream.
    streamed BOOLEAN NOT NULL,
    -- The HTTP status the client got. NULL when the client left before
    -- Gatekeeper sent one: during the first-byte wait, or while a whole reply
    -- was being read.
    status SMALLINT NULL,
    -- How the exchange ended. completed: the reply reached the client in
    -- full, whatever its status (a passed-through 429 is completed).
    -- upstream_error_event: the stream carried the provider's own error
    -- event. stream_interrupted, stream_timed_out: the upstream broke off or
    -- went quiet mid-stream, and Gatekeeper sent its error event.
    -- client_disconnected: the client left first. upstream_unavailable,
    -- upstream_timeout, upstream_auth_failed: Gatekeeper answered 502, 504 or
    -- 502 before any reply byte.
    outcome TEXT NOT NULL CHECK (outcome IN (
        'completed',
        'upstream_error_event',
        'stream_interrupted',
        'stream_timed_out',
        'client_disconnected',
        'upstream_unavailable',
        'upstream_timeout',
        'upstream_auth_failed'
    )),
    -- Token counts as the provider reported them, NULL where it reported
    -- none, each in its provider's own meaning so a row can be checked
    -- against the provider's usage:
    --   input_tokens: OpenAI prompt_tokens, which include the cached and
    --     written tokens; Anthropic input_tokens, only the tokens after the
    --     last cache breakpoint.
    --   output_tokens: OpenAI completion_tokens; Anthropic output_tokens.
    --   cache_read_input_tokens: OpenAI prompt_tokens_details.cached_tokens;
    --     Anthropic cache_read_input_tokens.
    --   cache_write_input_tokens: OpenAI
    --     prompt_tokens_details.cache_write_tokens; Anthropic
    --     cache_creation_input_tokens.
    input_tokens BIGINT NULL,
    output_tokens BIGINT NULL,
    cache_read_input_tokens BIGINT NULL,
    cache_write_input_tokens BIGINT NULL,
    -- Integer micro-dollars. NULL when the price is not known: a model the
    -- price table does not list, a reply whose final usage never arrived, or
    -- a price modifier the table does not carry.
    cost_micro_usd BIGINT NULL,
    -- The as_of date of the price table that priced the row.
    price_date DATE NULL,
    -- From the request's arrival, before its body was read, to the end of
    -- the reply.
    latency_ms INTEGER NOT NULL,
    -- Streams only: until the first event that carried output.
    ttft_ms INTEGER NULL,
    -- For the response cache (S3).
    cache_hit BOOLEAN NOT NULL DEFAULT false
);
