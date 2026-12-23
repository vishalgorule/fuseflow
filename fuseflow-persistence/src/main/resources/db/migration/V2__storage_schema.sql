CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS execution;
CREATE SCHEMA IF NOT EXISTS tasks;
CREATE SCHEMA IF NOT EXISTS visibility;

-- Metadata store tables
CREATE TABLE metadata.namespaces (
    namespace_id UUID PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL,
    description TEXT,
    owner_email TEXT,
    retention_days INT NOT NULL DEFAULT 30,
    api_rate_limit_rps INT NOT NULL DEFAULT 0,
    task_queue_rate_limit_ops INT NOT NULL DEFAULT 0,
    history_archival BOOLEAN NOT NULL DEFAULT FALSE,
    visibility_archival BOOLEAN NOT NULL DEFAULT FALSE,
    archival_uri TEXT,
    replication_config JSONB,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE metadata.search_attributes (
    name TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE metadata.service_nodes (
    node_id TEXT PRIMARY KEY,
    role TEXT NOT NULL,
    address TEXT NOT NULL,
    heartbeat_at TIMESTAMPTZ NOT NULL,
    metadata JSONB
);

CREATE TABLE metadata.task_queue_metadata (
    namespace_id UUID NOT NULL,
    name TEXT NOT NULL,
    partition_count INT NOT NULL DEFAULT 4,
    rate_limit_ops_per_sec INT,
    versioning JSONB,
    created_at TIMESTAMPTZ NOT NULL,
    last_used_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (namespace_id, name)
);

CREATE TABLE metadata.request_id_records (
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (namespace_id, workflow_id, request_id)
);

-- Execution shard group tables
CREATE TABLE execution.shard_states (
    shard_id INT PRIMARY KEY,
    range_id BIGINT NOT NULL,
    owner_id TEXT,
    lease_expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE execution.current_executions (
    shard_id INT NOT NULL,
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    status TEXT NOT NULL,
    db_record_version BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (shard_id, namespace_id, workflow_id)
);

CREATE TABLE execution.executions (
    shard_id INT NOT NULL,
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    workflow_type TEXT NOT NULL,
    task_queue TEXT NOT NULL,
    status TEXT NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    close_time TIMESTAMPTZ,
    execution_time TIMESTAMPTZ,
    next_event_id BIGINT NOT NULL,
    db_record_version BIGINT NOT NULL,
    memo JSONB,
    search_attributes JSONB,
    build_id TEXT,
    parent_workflow_id TEXT,
    root_workflow_id TEXT,
    request_id TEXT,
    retention_days INT,
    PRIMARY KEY (shard_id, namespace_id, workflow_id, run_id)
);

CREATE TABLE execution.history_events (
    shard_id INT NOT NULL,
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    event_id BIGINT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    event_type TEXT NOT NULL,
    data JSONB NOT NULL,
    PRIMARY KEY (shard_id, namespace_id, workflow_id, run_id, event_id)
);

CREATE TABLE execution.execution_snapshots (
    shard_id INT NOT NULL,
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    snapshot_event_id BIGINT NOT NULL,
    state JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (shard_id, namespace_id, workflow_id, run_id, snapshot_event_id)
);

CREATE TABLE execution.shard_tasks (
    shard_id INT NOT NULL,
    task_id BIGSERIAL NOT NULL,
    task_kind TEXT NOT NULL,
    task_type TEXT NOT NULL,
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    visibility_time TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    state TEXT NOT NULL DEFAULT 'READY',
    attempt INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    dedupe_key TEXT,
    PRIMARY KEY (shard_id, task_id)
);

CREATE INDEX current_executions_ns_wf_idx
    ON execution.current_executions (namespace_id, workflow_id);
CREATE INDEX executions_ns_wf_idx
    ON execution.executions (namespace_id, workflow_id, start_time DESC);
CREATE INDEX shard_tasks_ready_idx
    ON execution.shard_tasks (shard_id, state, visibility_time, task_id);
CREATE UNIQUE INDEX shard_tasks_dedupe_idx
    ON execution.shard_tasks (shard_id, dedupe_key) WHERE dedupe_key IS NOT NULL;

-- Matching (task store) tables
CREATE TABLE tasks.queue_partitions (
    namespace_id UUID NOT NULL,
    queue_name TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    owner_id TEXT,
    range_id BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (namespace_id, queue_name, partition_key)
);

CREATE TABLE tasks.matching_tasks (
    namespace_id UUID NOT NULL,
    queue_name TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    task_id UUID NOT NULL,
    task_kind TEXT NOT NULL,
    routing_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    state TEXT NOT NULL DEFAULT 'READY',
    delivery_lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (namespace_id, queue_name, partition_key, task_id)
);

CREATE INDEX matching_tasks_ready_idx
    ON tasks.matching_tasks (namespace_id, queue_name, partition_key, state, created_at);

-- Visibility tables
CREATE TABLE visibility.visibility (
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    workflow_type TEXT NOT NULL,
    task_queue TEXT NOT NULL,
    status TEXT NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    close_time TIMESTAMPTZ,
    execution_time TIMESTAMPTZ,
    history_length BIGINT NOT NULL DEFAULT 0,
    memo JSONB,
    parent_workflow_id TEXT,
    root_workflow_id TEXT,
    update_time TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (namespace_id, workflow_id, run_id)
);

CREATE TABLE visibility.visibility_attributes (
    namespace_id UUID NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    attr_name TEXT NOT NULL,
    attr_index INT NOT NULL DEFAULT 0,
    value_text TEXT,
    value_num DOUBLE PRECISION,
    value_bool BOOLEAN,
    value_time TIMESTAMPTZ,
    value_tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', value_text)) STORED,
    PRIMARY KEY (namespace_id, workflow_id, run_id, attr_name, attr_index)
);

CREATE INDEX visibility_ns_status_start_idx
    ON visibility.visibility (namespace_id, status, start_time DESC);
CREATE INDEX visibility_ns_type_status_start_idx
    ON visibility.visibility (namespace_id, workflow_type, status, start_time DESC);
CREATE INDEX visibility_ns_wf_start_idx
    ON visibility.visibility (namespace_id, workflow_id, start_time DESC);
CREATE INDEX visibility_attributes_text_idx
    ON visibility.visibility_attributes (namespace_id, attr_name, value_text);
CREATE INDEX visibility_attributes_num_idx
    ON visibility.visibility_attributes (namespace_id, attr_name, value_num);
CREATE INDEX visibility_attributes_bool_idx
    ON visibility.visibility_attributes (namespace_id, attr_name, value_bool);
CREATE INDEX visibility_attributes_time_idx
    ON visibility.visibility_attributes (namespace_id, attr_name, value_time);
CREATE INDEX visibility_attributes_tsv_idx
    ON visibility.visibility_attributes USING GIN (value_tsv);

INSERT INTO fuseflow_meta (key, value) VALUES ('schema_version', '2')
    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
