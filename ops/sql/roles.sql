-- Least-privilege Postgres roles for FuseFlow reference deployment.
-- Passwords are supplied by the deployment secret manager; replace placeholders at deploy time.
-- Do not grant table ownership to runtime service roles.

CREATE ROLE fuseflow_migrator LOGIN PASSWORD 'replace-from-secret-manager';
CREATE ROLE fuseflow_api LOGIN PASSWORD 'replace-from-secret-manager';
CREATE ROLE fuseflow_history LOGIN PASSWORD 'replace-from-secret-manager';
CREATE ROLE fuseflow_matching LOGIN PASSWORD 'replace-from-secret-manager';

GRANT USAGE ON SCHEMA metadata TO fuseflow_api, fuseflow_history, fuseflow_matching;

-- Runtime services read metadata; API owns auth, namespace, and schedule writes.
GRANT SELECT ON ALL TABLES IN SCHEMA metadata TO fuseflow_history, fuseflow_matching;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA metadata TO fuseflow_api;

-- History owns execution, visibility, and archive tables.
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA execution TO fuseflow_history;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA visibility TO fuseflow_history;

-- Matching owns queue ownership and task tables.
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA matching TO fuseflow_matching;

-- Internal worker needs metadata schedule state and rebalance metadata only.
GRANT SELECT, INSERT, UPDATE, DELETE ON metadata.schedule_runs TO fuseflow_history;
GRANT SELECT, INSERT, UPDATE, DELETE ON metadata.schedules TO fuseflow_history;

-- Migrator owns schema DDL and is not used by services at runtime.
GRANT ALL PRIVILEGES ON SCHEMA metadata, execution, visibility, matching TO fuseflow_migrator;

-- Future tables created by the migrator inherit the runtime grants.
ALTER DEFAULT PRIVILEGES FOR ROLE fuseflow_migrator IN SCHEMA metadata
    GRANT SELECT ON TABLES TO fuseflow_history, fuseflow_matching;
ALTER DEFAULT PRIVILEGES FOR ROLE fuseflow_migrator IN SCHEMA metadata
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO fuseflow_api;
ALTER DEFAULT PRIVILEGES FOR ROLE fuseflow_migrator IN SCHEMA execution
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO fuseflow_history;
ALTER DEFAULT PRIVILEGES FOR ROLE fuseflow_migrator IN SCHEMA visibility
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO fuseflow_history;
ALTER DEFAULT PRIVILEGES FOR ROLE fuseflow_migrator IN SCHEMA matching
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO fuseflow_matching;
