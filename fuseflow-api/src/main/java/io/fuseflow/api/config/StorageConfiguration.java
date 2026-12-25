package io.fuseflow.api.config;

import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.engine.HistoryRuntime;
import io.fuseflow.history.matching.MatchingStub;
import io.fuseflow.history.matching.TaskStoreMatchingStub;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.postgres.PostgresTaskStore;
import io.fuseflow.persistence.postgres.PostgresVisibilityStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.VisibilityStore;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;

/**
 * Wires the Postgres stores, the M2 matching stub, and the history core into the API process. This
 * is the single-process dev mode; separate history and matching services replace the in-process
 * wiring in later milestones.
 */
@Configuration
public class StorageConfiguration {

    @Bean
    public ShardMap shardMap(
            @Value("${fuseflow.shard-count:4096}") int shardCount,
            @Value("${fuseflow.shards-per-group:256}") int shardsPerGroup) {
        return new ShardMap(shardCount, shardsPerGroup);
    }

    @Bean
    public MetadataStore metadataStore(
            DataSource dataSource, @Value("${fuseflow.migrate-on-start:false}") boolean migrateOnStart) {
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

    @Bean
    public VisibilityStore visibilityStore(DataSource dataSource) {
        return new PostgresVisibilityStore(dataSource);
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public MatchingStub matchingStub(
            TaskStore taskStore, MetadataStore metadataStore, Clock clock) {
        return new TaskStoreMatchingStub(taskStore, metadataStore, clock);
    }

    @Bean
    public HistoryEngine historyEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matchingStub,
            ShardMap shardMap,
            @Value("${fuseflow.history.node-id:dev-history-1}") String nodeId,
            @Value("${fuseflow.history.shard-lease-ttl:20s}") Duration shardLeaseTtl,
            Clock clock) {
        return new HistoryEngine(
                executionStore,
                metadataStore,
                visibilityStore,
                matchingStub,
                shardMap,
                nodeId,
                shardLeaseTtl,
                clock);
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnProperty(
            prefix = "fuseflow.history",
            name = "runtime-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public HistoryRuntime historyRuntime(
            HistoryEngine historyEngine,
            @Value("${fuseflow.history.tick-interval:100ms}") Duration tickInterval,
            @Value("${fuseflow.history.renew-interval:5s}") Duration renewInterval) {
        return new HistoryRuntime(historyEngine, tickInterval, renewInterval);
    }
}
