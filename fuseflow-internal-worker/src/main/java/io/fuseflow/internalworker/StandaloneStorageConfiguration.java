package io.fuseflow.internalworker;

import io.fuseflow.api.v1.StartWorkflowExecutionResponse;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.postgres.PostgresTaskStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;

import javax.sql.DataSource;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

/**
 * Store beans for the standalone internal-worker service. Tests that include this worker inside
 * the API process reuse the API store beans instead.
 */
@Configuration
public class StandaloneStorageConfiguration {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public MetadataStore metadataStore(
            DataSource dataSource,
            @Value("${fuseflow.migrate-on-start:false}") boolean migrateOnStart) {
        if (migrateOnStart) {
            PersistenceMigrations.migrateAndVerify(dataSource);
        }
        return new PostgresMetadataStore(dataSource);
    }

    @Bean
    public ExecutionStore executionStore(DataSource dataSource) {
        return new PostgresExecutionStore(dataSource);
    }

    @Bean
    public TaskStore taskStore(DataSource dataSource) {
        return new PostgresTaskStore(dataSource);
    }
}
