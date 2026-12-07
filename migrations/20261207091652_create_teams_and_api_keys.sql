-- Teams own API keys. Made with `gatekeeper teams create <name>`.
CREATE TABLE teams (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    -- Lower-case letters, digits and hyphens: safe to print anywhere.
    name TEXT NOT NULL UNIQUE CHECK (name ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Gatekeeper API keys, kept as SHA-256 hashes only (Rule 2): the full key
-- is printed once, at creation, and never stored.
CREATE TABLE api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id UUID NOT NULL REFERENCES teams (id),
    -- SHA-256 of the whole key, `gk_` included.
    key_hash BYTEA NOT NULL UNIQUE CHECK (octet_length(key_hash) = 32),
    -- The key's first 8 characters, so people can tell keys apart.
    prefix TEXT NOT NULL CHECK (char_length(prefix) = 8),
    -- NULL means the gateway's configured default.
    rate_limit_per_minute INTEGER NULL CHECK (rate_limit_per_minute BETWEEN 1 AND 60000000),
    rate_limit_burst INTEGER NULL CHECK (rate_limit_burst BETWEEN 1 AND 1000000),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Set by `gatekeeper keys revoke`. A revoked key is refused at once.
    revoked_at TIMESTAMPTZ NULL
);

-- Rows written from S2 on name their team and key; rows from before S2
-- have neither.
ALTER TABLE usage_events
    ADD CONSTRAINT usage_events_team_id_fkey FOREIGN KEY (team_id) REFERENCES teams (id),
    ADD CONSTRAINT usage_events_key_id_fkey FOREIGN KEY (key_id) REFERENCES api_keys (id),
    ADD CONSTRAINT usage_events_team_and_key CHECK ((team_id IS NULL) = (key_id IS NULL));
