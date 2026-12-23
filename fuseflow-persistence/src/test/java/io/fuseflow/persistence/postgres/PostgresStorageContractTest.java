package io.fuseflow.persistence.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.persistence.contract.AbstractStorageContractTest;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.migration.SchemaReadiness;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.VisibilityStore;

import javax.sql.DataSource;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs the shared storage contract suite against the Postgres reference backend.
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresStorageContractTest extends AbstractStorageContractTest {

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    private static DataSource dataSource;

    @BeforeAll
    static void setUp() {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setUrl(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        dataSource = ds;
        PersistenceMigrations.migrateAndVerify(dataSource);
    }

    @Override
    protected MetadataStore metadataStore() {
        return new PostgresMetadataStore(dataSource);
    }

    @Override
    protected ExecutionStore executionStore() {
        return new PostgresExecutionStore(dataSource);
    }

    @Override
    protected TaskStore taskStore() {
        return new PostgresTaskStore(dataSource);
    }

    @Override
    protected VisibilityStore visibilityStore() {
        return new PostgresVisibilityStore(dataSource);
    }

    @Override
    protected TaskStore taskStoreWithBacklogCap(int cap) {
        return new PostgresTaskStore(dataSource, PostgresTaskStore.DEFAULT_SCHEMA, cap);
    }

    @Test
    void schemaReadinessMatchesMigration() {
        assertTrue(SchemaReadiness.isReady(dataSource));
        assertEquals("2", SchemaReadiness.EXPECTED_SCHEMA_VERSION);
    }
}
