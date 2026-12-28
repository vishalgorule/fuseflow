-- M7 shard move state fields and indexes
ALTER TABLE metadata.shard_moves
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS attempt INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS error TEXT;

CREATE INDEX IF NOT EXISTS shard_moves_state_idx
    ON metadata.shard_moves (state, shard_id);

CREATE INDEX IF NOT EXISTS shard_placement_status_idx
    ON metadata.shard_placement (status);

UPDATE fuseflow_meta SET value = '8' WHERE key = 'schema_version';
