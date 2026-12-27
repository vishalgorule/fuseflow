-- M5: schedules, schedule run history, and archive index
CREATE TABLE metadata.schedules (
    namespace_id UUID NOT NULL,
    schedule_id TEXT NOT NULL,
    spec JSONB NOT NULL,
    action JSONB NOT NULL,
    overlap_policy TEXT NOT NULL,
    catch_up_window_ms BIGINT NOT NULL,
    jitter_ms BIGINT NOT NULL,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    next_fire_time TIMESTAMPTZ,
    last_fire_time TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (namespace_id, schedule_id)
);

CREATE TABLE metadata.schedule_runs (
    run_seq BIGSERIAL PRIMARY KEY,
    namespace_id UUID NOT NULL,
    schedule_id TEXT NOT NULL,
    fire_time TIMESTAMPTZ NOT NULL,
    fire_key TEXT NOT NULL,
    workflow_id TEXT,
    run_id UUID,
    outcome TEXT NOT NULL,
    message TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE (namespace_id, schedule_id, fire_key)
);

CREATE INDEX schedule_runs_recent_idx
    ON metadata.schedule_runs (namespace_id, schedule_id, created_at DESC, run_seq DESC);

CREATE TABLE metadata.archive_index (
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    namespace_name TEXT NOT NULL,
    history_uri TEXT NOT NULL,
    visibility_uri TEXT,
    archived_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (namespace_id, workflow_id, run_id)
);

UPDATE fuseflow_meta SET value = '5' WHERE key = 'schema_version';
