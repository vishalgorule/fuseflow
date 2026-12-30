package io.fuseflow.api.config;

import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.engine.HistoryRuntime;
import io.fuseflow.history.gateway.GrpcMatchingStub;
import io.fuseflow.history.grpc.HistoryGrpcService;
import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.matching.engine.MatchingRuntime;
import io.fuseflow.matching.grpc.MatchingGrpcService;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresTaskStore;
import io.fuseflow.persistence.postgres.PostgresVisibilityStore;
import io.fuseflow.persistence.routing.ExecutionGroupEndpoints;
import io.fuseflow.persistence.routing.ExecutionGroups;
import io.fuseflow.persistence.routing.PlacementCache;
import io.fuseflow.persistence.routing.ShardMoveWorker;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.VisibilityStore;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Single-JVM development profile: runs history and matching in process behind their gRPC
 * boundaries so the API image can serve a full test stack without separate services.
 */
@Configuration
@Profile("dev")
class DevBackendConfiguration {

    @Bean
    public ExecutionGroups executionGroups(
            DataSource dataSource,
            @Value("${fuseflow.execution.group-id:exec-1}") String defaultGroupId,
            @Value("${fuseflow.execution.groups:}") String groupEndpoints,
            @Value("${spring.datasource.url:}") String defaultUrl,
            @Value("${spring.datasource.username:fuseflow}") String username,
            @Value("${spring.datasource.password:fuseflow}") String password,
            @Value("${fuseflow.migrate-on-start:false}") boolean migrateOnStart) {
        Map<String, ExecutionStore> stores = new LinkedHashMap<>();
        for (ExecutionGroupEndpoints.GroupEndpoint endpoint :
                ExecutionGroupEndpoints.parse(groupEndpoints, defaultGroupId, defaultUrl)) {
            DataSource groupSource;
            if (endpoint.jdbcUrl().equals(defaultUrl) || groupEndpoints.isBlank()) {
                groupSource = dataSource;
            } else {
                DriverManagerDataSource extra =
                        new DriverManagerDataSource(endpoint.jdbcUrl(), username, password);
                if (migrateOnStart) {
                    PersistenceMigrations.migrateAndVerify(extra);
                }
                groupSource = extra;
            }
            stores.put(endpoint.groupId(), new PostgresExecutionStore(groupSource));
        }
        return new ExecutionGroups(stores);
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
    public PlacementCache placementCache(
            MetadataStore metadataStore,
            Clock clock,
            @Value("${fuseflow.placement-refresh-interval:2s}") Duration refreshInterval) {
        return new PlacementCache(metadataStore, refreshInterval, clock);
    }

    @Bean
    public ExecutionStore executionStore(
            ExecutionGroups executionGroups, PlacementCache placementCache) {
        return executionGroups.routing(placementCache);
    }

    @Bean
    public ShardMoveWorker shardMoveWorker(
            MetadataStore metadataStore,
            ExecutionGroups executionGroups,
            Clock clock,
            @Value("${fuseflow.history.shard-move.safety-window:30s}") Duration safetyWindow,
            @Value("${fuseflow.history.shard-move.wave-size:8}") int waveSize) {
        return new ShardMoveWorker(
                metadataStore, executionGroups.stores(), clock, safetyWindow, waveSize);
    }

    @Bean
    public ArchivalStore archivalStore() {
        return new NoopArchivalStore();
    }

    @Bean
    public MatchingEngine matchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            @Value("${fuseflow.matching.node-id:matching-1}") String nodeId,
            @Value("${fuseflow.matching.node-address:${fuseflow.matching.node-id:matching-1}}")
                    String nodeAddress,
            @Value("${fuseflow.matching.partition-lease-ttl:20s}") Duration partitionLeaseTtl,
            @Value("${fuseflow.matching.poll-interval:50ms}") Duration pollInterval,
            @Value("${fuseflow.matching.workflow-delivery-lease:15s}")
                    Duration workflowDeliveryLease,
            @Value("${fuseflow.matching.activity-delivery-lease:305s}")
                    Duration activityDeliveryLease,
            @Value("${fuseflow.matching.poller-active-window:30s}") Duration pollerActiveWindow,
            @Value("${fuseflow.matching.alert-window:60s}") Duration alertWindow,
            @Value("${fuseflow.matching.max-ready-backlog-per-partition:100000}")
                    long maxReadyBacklogPerPartition,
            @Value("${fuseflow.matching.default-partition-count:4}")
                    int defaultPartitionCount,
            @Value("${fuseflow.matching.max-partitions-per-node:0}")
                    int maxPartitionsPerNode) {
        return new MatchingEngine(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                nodeAddress,
                partitionLeaseTtl,
                pollInterval,
                workflowDeliveryLease,
                activityDeliveryLease,
                pollerActiveWindow,
                alertWindow,
                maxReadyBacklogPerPartition,
                defaultPartitionCount,
                maxPartitionsPerNode);
    }

    @Bean(destroyMethod = "close")
    public InProcessGrpcServer matchingServer(
            MatchingEngine matchingEngine,
            @Value("${fuseflow.matching.inprocess-name:fuseflow-dev-matching}")
                    String inprocessName)
            throws IOException {
        return new InProcessGrpcServer(
                InProcessServerBuilder.forName(inprocessName)
                        .directExecutor()
                        .addService(new MatchingGrpcService(matchingEngine))
                        .build()
                        .start());
    }

    @Bean(destroyMethod = "close")
    public GrpcMatchingStub matchingStub(
            InProcessGrpcServer matchingServer,
            @Value("${fuseflow.matching.inprocess-name:fuseflow-dev-matching}")
                    String inprocessName) {
        ManagedChannel channel =
                InProcessChannelBuilder.forName(inprocessName).directExecutor().build();
        return new GrpcMatchingStub(channel, Duration.ofSeconds(30));
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    public MatchingRuntime matchingRuntime(
            MatchingEngine engine,
            @Value("${fuseflow.matching.tick-interval:1s}") Duration tickInterval,
            @Value("${fuseflow.matching.renew-interval:5s}") Duration renewInterval,
            @Value("${fuseflow.matching.claim-interval:2s}") Duration claimInterval) {
        return new MatchingRuntime(engine, tickInterval, renewInterval, claimInterval);
    }

    @Bean
    public HistoryEngine historyEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matchingStub,
            ShardMap shardMap,
            ArchivalStore archivalStore,
            Clock clock,
            @Value("${fuseflow.history.node-id:history-1}") String nodeId,
            @Value("${fuseflow.history.node-address:${fuseflow.history.node-id:history-1}}")
                    String nodeAddress,
            @Value("${fuseflow.history.shard-lease-ttl:20s}") Duration shardLeaseTtl,
            @Value("${fuseflow.history.retention-override:PT0S}") Duration retentionOverride,
            @Value("${fuseflow.history.archive-alert-window:5m}") Duration archiveAlertWindow,
            @Value("${fuseflow.history.long-poll-timeout:20s}") Duration longPollTimeout,
            @Value("${fuseflow.history.max-shards-per-node:0}") int maxShardsPerNode) {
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
                nodeAddress,
                shardLeaseTtl,
                clock,
                archivalStore,
                effectiveOverride,
                archiveAlertWindow,
                longPollTimeout,
                maxShardsPerNode);
    }

    @Bean(destroyMethod = "close")
    public InProcessGrpcServer historyServer(
            HistoryEngine historyEngine,
            @Value("${fuseflow.history.inprocess-name:fuseflow-dev-history}")
                    String inprocessName)
            throws IOException {
        return new InProcessGrpcServer(
                InProcessServerBuilder.forName(inprocessName)
                        .directExecutor()
                        .addService(new HistoryGrpcService(historyEngine))
                        .build()
                        .start());
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    public HistoryRuntime historyRuntime(
            HistoryEngine historyEngine,
            ShardMoveWorker shardMoveWorker,
            @Value("${fuseflow.history.tick-interval:100ms}") Duration tickInterval,
            @Value("${fuseflow.history.renew-interval:5s}") Duration renewInterval,
            @Value("${fuseflow.history.claim-interval:2s}") Duration claimInterval,
            @Value("${fuseflow.history.shard-move.interval:250ms}") Duration moveInterval) {
        return new HistoryRuntime(
                historyEngine,
                tickInterval,
                renewInterval,
                claimInterval,
                moveInterval,
                shardMoveWorker);
    }

    static final class InProcessGrpcServer implements AutoCloseable {

        private final Server server;

        InProcessGrpcServer(Server server) {
            this.server = server;
        }

        @Override
        public void close() {
            server.shutdownNow();
            try {
                server.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
