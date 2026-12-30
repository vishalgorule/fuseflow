package io.fuseflow.persistence.migration;

import org.flywaydb.core.Flyway;

import javax.sql.DataSource;

/**
 * Flyway migration runner for the storage schemas.
 */
public final class PersistenceMigrations {

    public static final String MIGRATION_LOCATION = "classpath:db/migration";

    private PersistenceMigrations() {
    }

    /**
     * Applies all pending migrations.
     */
    public static void migrate(DataSource dataSource) {
        int retries = connectRetries();
        Flyway.configure()
                .dataSource(dataSource)
                .locations(MIGRATION_LOCATION)
                .connectRetries(retries)
                .connectRetriesInterval(2)
                .load()
                .migrate();
    }

    private static int connectRetries() {
        String value = System.getenv("FUSEFLOW_DB_CONNECT_RETRIES");
        if (value == null || value.isBlank()) {
            return 10;
        }
        try {
            return Math.max(0, Integer.parseInt(value.trim()));
        } catch (NumberFormatException e) {
            return 10;
        }
    }

    /**
     * Applies all pending migrations and verifies the schema version compatibility row.
     */
    public static void migrateAndVerify(DataSource dataSource) {
        migrate(dataSource);
        SchemaReadiness.requireReady(dataSource);
    }

    /**
     * Migration job entry point: {@code <jdbcUrl> <user> <password>} or env vars.
     */
    public static void main(String[] args) {
        String url =
                args.length > 0
                        ? args[0]
                        : env("FUSEFLOW_DB_URL", "jdbc:postgresql://localhost:5432/fuseflow_metadata");
        String user = args.length > 1 ? args[1] : env("FUSEFLOW_DB_USER", "fuseflow");
        String password = args.length > 2 ? args[2] : env("FUSEFLOW_DB_PASSWORD", "fuseflow");
        DataSource dataSource = new SimpleDataSource(url, user, password);
        migrateAndVerify(dataSource);
        System.out.println(
                "FuseFlow storage schema is at version " + SchemaReadiness.EXPECTED_SCHEMA_VERSION);
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
