CREATE TABLE fuseflow_meta (
    key text PRIMARY KEY,
    value text NOT NULL
);

INSERT INTO fuseflow_meta (key, value) VALUES ('schema_version', '1');
