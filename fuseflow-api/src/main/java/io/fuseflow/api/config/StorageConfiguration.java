package io.fuseflow.api.config;

import io.fuseflow.api.support.SystemNamespaces;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.engine.HistoryRuntime;
import io.fuseflow.history.matching.MatchingStub;
import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.matching.engine.MatchingRuntime;
import io.fuseflow.persistence.archival.S3ArchivalConfig;
import io.fuseflow.persistence.archival.S3ArchivalStore;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.postgres.PostgresTaskStore;
import io.fuseflow.persistence.postgres.PostgresVisibilityStore;
import io.fuseflow.persistence.routing.ClusterBootstrap;
import io.fuseflow.persistence.routing.PlacementCache;
import io.fuseflow.persistence.routing.RoutingExecutionStore;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.ShardGroup;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Wires the Postgres stores, the M3 matching engine, and the history core into the API process.
 * This is the single-process dev mode; separate history and matching services replace the
 * in-process wiring in later milestones.
 */
@Configuration
public class StorageConfiguration {

    @Bean
    public ShardMap shardMap(@Value("${fuseflow.shard-count:4096}") int shardCount) {
        return new ShardMap(shardCount);
    }

    @Bean
    public MetadataStore metadataStore(
            DataSource dataSource,
            ShardMap shardMap,
            @Value("${fuseflow.migrate-on-start:false}") boolean migrateOnStart,
            @Value("${fuseflow.bootstrap-topology-on-start:true}") boolean bootstrapTopologyOnStart,
            @Value("${fuseflow.execution.group-id:exec-1}") String groupId,
            @Value("${spring.datasource.url:local}") String endpoint,
            Clock clock) {
        if (migrateOnStart) {
            PersistenceMigrations.migrateAndVerify(dataSource);
        }
        PostgresMetadataStore metadataStore = new PostgresMetadataStore(dataSource);
        if (migrateOnStart || bootstrapTopologyOnStart) {
            Instant now = clock.instant();
            ClusterBootstrap.ensureInitialized(
                    metadataStore,
                    shardMap.shardCount(),
                    List.of(
                            new ShardGroup(
                                    groupId,
                                    endpoint,
                                    ShardRing.DEFAULT_WEIGHT,
                                    ShardGroup.Status.ACTIVE,
                                    now)),
                    now);
        }
        return metadataStore;
    }

    @Bean
    public PlacementCache placementCache(
            MetadataStore metadataStore,
            Clock clock,
            @Value("${fuseflow.placement-refresh-interval:2s}") Duration refreshInterval) {
        return new PlacementCache(metadataStore, refreshInterval, clock);
    }

    @Bean
    public ExecutionStore executionStore(
            DataSource dataSource,
            PlacementCache placementCache,
            @Value("${fuseflow.execution.group-id:exec-1}") String groupId) {
        PostgresExecutionStore groupStore = new PostgresExecutionStore(dataSource);
        return new RoutingExecutionStore(placementCache, Map.of(groupId, groupStore));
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
    public ArchivalStore archivalStore(
            @Value("${fuseflow.archival.endpoint:}") String endpoint,
            @Value("${fuseflow.archival.region:us-east-1}") String region,
            @Value("${fuseflow.archival.bucket:}") String bucket,
            @Value("${fuseflow.archival.prefix:}") String prefix,
            @Value("${fuseflow.archival.access-key:}") String accessKey,
            @Value("${fuseflow.archival.secret-key:}") String secretKey,
            @Value("${fuseflow.archival.path-style:true}") boolean pathStyle) {
        if (bucket == null || bucket.isBlank()) {
            return new NoopArchivalStore();
        }
        return new S3ArchivalStore(
                new S3ArchivalConfig(
                        endpoint, region, bucket, prefix, accessKey, secretKey, pathStyle));
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public MatchingEngine matchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            @Value("${fuseflow.matching.node-id:matching-1}") String nodeId,
            @Value("${fuseflow.matching.partition-lease-ttl:20s}") Duration partitionLeaseTtl,
            @Value("${fuseflow.matching.poll-interval:50ms}") Duration pollInterval,
            @Value("${fuseflow.matching.workflow-delivery-lease:15s}") Duration workflowDeliveryLease,
            @Value("${fuseflow.matching.activity-delivery-lease:305s}") Duration activityDeliveryLease,
            @Value("${fuseflow.matching.poller-active-window:30s}") Duration pollerActiveWindow,
            @Value("${fuseflow.matching.alert-window:60s}") Duration alertWindow,
            @Value("${fuseflow.matching.max-ready-backlog-per-partition:100000}")
                    long maxReadyBacklogPerPartition) {
        return new MatchingEngine(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                partitionLeaseTtl,
                pollInterval,
                workflowDeliveryLease,
                activityDeliveryLease,
                pollerActiveWindow,
                alertWindow,
                maxReadyBacklogPerPartition);
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnProperty(
            prefix = "fuseflow.matching",
            name = "runtime-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public MatchingRuntime matchingRuntime(
            MatchingEngine matchingEngine,
            @Value("${fuseflow.matching.tick-interval:1s}") Duration tickInterval,
            @Value("${fuseflow.matching.renew-interval:5s}") Duration renewInterval) {
        return new MatchingRuntime(matchingEngine, tickInterval, renewInterval);
    }

    @Bean
    public HistoryEngine historyEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matchingStub,
            ShardMap shardMap,
            ArchivalStore archivalStore,
            @Value("${fuseflow.history.node-id:dev-history-1}") String nodeId,
            @Value("${fuseflow.history.shard-lease-ttl:20s}") Duration shardLeaseTtl,
            @Value("${fuseflow.history.retention-override:PT0S}") Duration retentionOverride,
            @Value("${fuseflow.history.archive-alert-window:5m}") Duration archiveAlertWindow,
            Clock clock) {
        Duration effectiveOverride =
                retentionOverride == null || retentionOverride.isZero()
                        ? null
                        : retentionOverride;
        return new HistoryEngine(
                executionStore,
                metadataStore,
                visibilityStore,
                matchingStub,
                shardMap,
                nodeId,
                shardLeaseTtl,
                clock,
                archivalStore,
                effectiveOverride,
                archiveAlertWindow);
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
