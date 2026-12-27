-- M6: dashboard users, refresh tokens, and API keys
CREATE TABLE metadata.users (
    user_id UUID PRIMARY KEY,
    username TEXT UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL,
    namespace_bindings JSONB NOT NULL DEFAULT '[]',
    disabled BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE metadata.refresh_tokens (
    token_hash TEXT PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES metadata.users(user_id) ON DELETE CASCADE,
    issued_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ
);

CREATE INDEX refresh_tokens_user_idx
    ON metadata.refresh_tokens (user_id);

CREATE TABLE metadata.api_keys (
    key_id UUID PRIMARY KEY,
    key_hash TEXT UNIQUE NOT NULL,
    namespace_id UUID,
    scope TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ
);

CREATE INDEX api_keys_namespace_idx
    ON metadata.api_keys (namespace_id);

UPDATE fuseflow_meta SET value = '7' WHERE key = 'schema_version';
