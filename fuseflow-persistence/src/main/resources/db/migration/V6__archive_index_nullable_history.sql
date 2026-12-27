-- Allow visibility-only archival index rows.
ALTER TABLE metadata.archive_index ALTER COLUMN history_uri DROP NOT NULL;

UPDATE fuseflow_meta SET value = '6' WHERE key = 'schema_version';
