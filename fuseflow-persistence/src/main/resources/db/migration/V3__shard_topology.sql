-- Shard group topology and placement in the metadata database
CREATE TABLE metadata.cluster_metadata (
    cluster_id UUID PRIMARY KEY,
    shard_count INT NOT NULL,
    ring_version BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    schema_version TEXT NOT NULL
);

CREATE TABLE metadata.shard_groups (
    group_id TEXT PRIMARY KEY,
    endpoint TEXT NOT NULL,
    weight INT NOT NULL,
    status TEXT NOT NULL,
    added_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE metadata.shard_placement (
    shard_id INT PRIMARY KEY,
    group_id TEXT NOT NULL REFERENCES metadata.shard_groups(group_id),
    status TEXT NOT NULL,
    version BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE metadata.shard_moves (
    move_id UUID PRIMARY KEY,
    shard_id INT NOT NULL,
    from_group TEXT NOT NULL,
    to_group TEXT NOT NULL,
    state TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ
);

CREATE INDEX shard_placement_group_idx
    ON metadata.shard_placement (group_id);

UPDATE fuseflow_meta SET value = '3' WHERE key = 'schema_version';
