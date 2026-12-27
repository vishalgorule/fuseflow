package io.fuseflow.api;

import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.engine.HistoryRuntime;
import io.fuseflow.history.gateway.GrpcMatchingStub;
import io.fuseflow.history.grpc.HistoryGrpcService;
import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.matching.engine.MatchingRuntime;
import io.fuseflow.matching.grpc.MatchingGrpcService;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresTaskStore;
import io.fuseflow.persistence.postgres.PostgresVisibilityStore;
import io.fuseflow.persistence.routing.PlacementCache;
import io.fuseflow.persistence.routing.RoutingExecutionStore;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.VisibilityStore;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

import javax.sql.DataSource;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Test harness that runs history and matching services in-process behind their gRPC endpoints.
 * API clients use the real gRPC boundaries; engines and stores are exposed as beans for test
 * assertions and fault-injection tests.
 */
@TestConfiguration
public class TestHistoryMatchingConfiguration {

    @Bean
    public ExecutionStore executionStore(
            DataSource dataSource,
            PlacementCache placementCache,
            @Value("${fuseflow.execution.group-id:exec-1}") String groupId) {
        PostgresExecutionStore groupStore = new PostgresExecutionStore(dataSource);
        return new RoutingExecutionStore(placementCache, Map.of(groupId, groupStore));
    }

    @Bean
    public PlacementCache placementCache(
            MetadataStore metadataStore,
            Clock clock,
            @Value("${fuseflow.placement-refresh-interval:2s}") Duration refreshInterval) {
        return new PlacementCache(metadataStore, refreshInterval, clock);
    }

    @Bean
    public VisibilityStore visibilityStore(DataSource dataSource) {
        return new PostgresVisibilityStore(dataSource);
    }

    @Bean
    public TaskStore taskStore(DataSource dataSource) {
        return new PostgresTaskStore(dataSource);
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
                    int defaultPartitionCount) {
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
                defaultPartitionCount);
    }

    @Bean(destroyMethod = "close")
    public InProcessServer matchingServer(
            MatchingEngine matchingEngine,
            @Value("${fuseflow.matching.inprocess-name}") String inprocessName)
            throws IOException {
        Server server =
                InProcessServerBuilder.forName(inprocessName)
                        .directExecutor()
                        .addService(new MatchingGrpcService(matchingEngine))
                        .build()
                        .start();
        return new InProcessServer(server);
    }

    @Bean(destroyMethod = "close")
    public GrpcMatchingStub matchingStub(
            InProcessServer matchingServer,
            @Value("${fuseflow.matching.inprocess-name}") String inprocessName) {
        ManagedChannel channel =
                InProcessChannelBuilder.forName(inprocessName).directExecutor().build();
        return new GrpcMatchingStub(channel, Duration.ofSeconds(30));
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    public MatchingRuntime matchingRuntime(
            MatchingEngine matchingEngine,
            @Value("${fuseflow.matching.tick-interval:1s}") Duration tickInterval,
            @Value("${fuseflow.matching.renew-interval:5s}") Duration renewInterval) {
        return new MatchingRuntime(matchingEngine, tickInterval, renewInterval);
    }

    @Bean
    public ArchivalStore archivalStore() {
        return new SwitchableArchivalStore();
    }

    @Bean
    public HistoryEngine historyEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matchingStub,
            ShardMap shardMap,
            ArchivalStore archivalStore,
            @Value("${fuseflow.history.node-id:history-1}") String nodeId,
            @Value("${fuseflow.history.node-address:${fuseflow.history.node-id:history-1}}")
                    String nodeAddress,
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
                nodeAddress,
                shardLeaseTtl,
                clock,
                archivalStore,
                effectiveOverride,
                archiveAlertWindow);
    }

    @Bean(destroyMethod = "close")
    public InProcessServer historyServer(
            HistoryEngine historyEngine,
            @Value("${fuseflow.history.inprocess-name}") String inprocessName)
            throws IOException {
        Server server =
                InProcessServerBuilder.forName(inprocessName)
                        .directExecutor()
                        .addService(new HistoryGrpcService(historyEngine))
                        .build()
                        .start();
        return new InProcessServer(server);
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    public HistoryRuntime historyRuntime(
            HistoryEngine historyEngine,
            @Value("${fuseflow.history.tick-interval:100ms}") Duration tickInterval,
            @Value("${fuseflow.history.renew-interval:5s}") Duration renewInterval) {
        return new HistoryRuntime(historyEngine, tickInterval, renewInterval);
    }

    public static final class InProcessServer implements AutoCloseable {
        private final Server server;

        InProcessServer(Server server) {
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
