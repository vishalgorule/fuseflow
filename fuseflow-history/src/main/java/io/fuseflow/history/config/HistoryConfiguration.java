package io.fuseflow.history.config;

import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.engine.HistoryRuntime;
import io.fuseflow.history.gateway.GrpcMatchingStub;
import io.fuseflow.persistence.archival.S3ArchivalConfig;
import io.fuseflow.persistence.archival.S3ArchivalStore;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.postgres.PostgresVisibilityStore;
import io.fuseflow.persistence.routing.PlacementCache;
import io.fuseflow.persistence.routing.RoutingExecutionStore;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.VisibilityStore;

import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;

/**
 * Wires the standalone history service: execution and visibility stores plus a gRPC client to
 * matching. History never creates task queue rows or reads the task store directly.
 */
@Configuration
public class HistoryConfiguration {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public ShardMap shardMap(@Value("${fuseflow.shard-count:4096}") int shardCount) {
        return new ShardMap(shardCount);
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

    @Bean(destroyMethod = "close")
    public GrpcMatchingStub matchingStub(
            @Value("${fuseflow.matching.endpoint:matching:9090}") String endpoint,
            @Value("${fuseflow.matching.inprocess-name:}") String inprocessName,
            @Value("${fuseflow.matching.rpc-timeout:30s}") Duration rpcTimeout) {
        ManagedChannel channel;
        if (inprocessName != null && !inprocessName.isBlank()) {
            channel = InProcessChannelBuilder.forName(inprocessName.trim()).directExecutor().build();
        } else {
            channel = NettyChannelBuilder.forTarget(endpoint).usePlaintext().build();
        }
        return new GrpcMatchingStub(channel, rpcTimeout);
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

    @Bean(initMethod = "start", destroyMethod = "close")
    public HistoryRuntime historyRuntime(
            HistoryEngine historyEngine,
            @Value("${fuseflow.history.tick-interval:100ms}") Duration tickInterval,
            @Value("${fuseflow.history.renew-interval:5s}") Duration renewInterval) {
        return new HistoryRuntime(historyEngine, tickInterval, renewInterval);
    }
}
