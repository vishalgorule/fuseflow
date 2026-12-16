-- Phase 0 baseline migration. Domain tables arrive in Phase 1.
CREATE TABLE fuseflow_meta (
    key        text PRIMARY KEY,
    value      text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO fuseflow_meta (key, value) VALUES ('schema_version', '1');
