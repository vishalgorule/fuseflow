package io.fuseflow.persistence.migration;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;

import javax.sql.DataSource;

/**
 * Schema version compatibility check used by services at startup.
 */
public final class SchemaReadiness {

    /**
     * Schema version expected by the current code. Keep in sync with the latest Flyway migration.
     */
    public static final String EXPECTED_SCHEMA_VERSION = "4";

    private SchemaReadiness() {
    }

    /**
     * Returns true if the store schema is present and at the expected version.
     */
    public static boolean isReady(DataSource dataSource) {
        try {
            String value =
                    JdbcClient.create(dataSource)
                            .sql("SELECT value FROM fuseflow_meta WHERE key = 'schema_version'")
                            .query(String.class)
                            .optional()
                            .orElse(null);
            return EXPECTED_SCHEMA_VERSION.equals(value);
        } catch (DataAccessException e) {
            return false;
        }
    }

    /**
     * Fails fast when the schema is missing or at an incompatible version.
     */
    public static void requireReady(DataSource dataSource) {
        if (!isReady(dataSource)) {
            throw new IllegalStateException(
                    "Store schema is not at expected version " + EXPECTED_SCHEMA_VERSION);
        }
    }
}
