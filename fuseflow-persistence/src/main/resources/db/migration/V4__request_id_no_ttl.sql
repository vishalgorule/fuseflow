-- Request ID dedupe records have no TTL. They live until the run is deleted at retention.
ALTER TABLE metadata.request_id_records DROP COLUMN expires_at;

UPDATE fuseflow_meta SET value = '4' WHERE key = 'schema_version';
