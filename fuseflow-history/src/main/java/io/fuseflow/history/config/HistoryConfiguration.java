package io.fuseflow.history.config;

import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.engine.HistoryRuntime;
import io.fuseflow.history.gateway.GrpcMatchingStub;
import io.fuseflow.persistence.archival.S3ArchivalConfig;
import io.fuseflow.persistence.archival.S3ArchivalStore;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.migration.SchemaReadiness;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.postgres.PostgresVisibilityStore;
import io.fuseflow.persistence.routing.ClusterPreset;
import io.fuseflow.persistence.routing.ExecutionGroupEndpoints;
import io.fuseflow.persistence.routing.ExecutionGroups;
import io.fuseflow.persistence.routing.PlacementCache;
import io.fuseflow.persistence.routing.ShardMoveWorker;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.VisibilityStore;

import com.zaxxer.hikari.HikariDataSource;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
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
    public HealthIndicator schemaHealthIndicator(DataSource dataSource, HistoryRuntime historyRuntime) {
        return () -> {
            boolean schemaReady = SchemaReadiness.isReady(dataSource);
            boolean runtimeReady = historyRuntime.isStarted();
            if (schemaReady && runtimeReady) {
                return Health.up()
                        .withDetail("schemaVersion", SchemaReadiness.EXPECTED_SCHEMA_VERSION)
                        .withDetail("runtime", "started")
                        .build();
            }
            return Health.down()
                    .withDetail("schemaReady", schemaReady)
                    .withDetail("runtimeReady", runtimeReady)
                    .build();
        };
    }

    @Bean
    public ShardMap shardMap(
            @Value("${fuseflow.shard-count:4096}") int shardCount,
            @Value("${fuseflow.cluster.preset:}") String preset) {
        ClusterPreset parsed = ClusterPreset.parse(preset);
        return new ShardMap(parsed == null ? shardCount : parsed.shardCount());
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

    @Bean(destroyMethod = "close")
    public ExecutionGroups executionGroups(
            DataSource dataSource,
            @Value("${fuseflow.execution.group-id:exec-1}") String defaultGroupId,
            @Value("${fuseflow.execution.groups:}") String groupEndpoints,
            @Value("${spring.datasource.url:}") String defaultUrl,
            @Value("${spring.datasource.username:fuseflow}") String username,
            @Value("${spring.datasource.password:fuseflow}") String password,
            @Value("${fuseflow.migrate-on-start:false}") boolean migrateOnStart) {
        Map<String, ExecutionStore> stores = new LinkedHashMap<>();
        List<AutoCloseable> closeables = new ArrayList<>();
        for (ExecutionGroupEndpoints.GroupEndpoint endpoint :
                ExecutionGroupEndpoints.parse(groupEndpoints, defaultGroupId, defaultUrl)) {
            DataSource groupSource;
            if (endpoint.jdbcUrl().equals(defaultUrl) || groupEndpoints.isBlank()) {
                groupSource = dataSource;
            } else {
                HikariDataSource extra = new HikariDataSource();
                extra.setJdbcUrl(endpoint.jdbcUrl());
                extra.setUsername(username);
                extra.setPassword(password);
                extra.setPoolName("fuseflow-exec-" + endpoint.groupId());
                extra.setMaximumPoolSize(10);
                if (migrateOnStart) {
                    PersistenceMigrations.migrateAndVerify(extra);
                }
                closeables.add(extra);
                groupSource = extra;
            }
            stores.put(endpoint.groupId(), new PostgresExecutionStore(groupSource));
        }
        return new ExecutionGroups(stores, closeables);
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
            @Value("${fuseflow.history.long-poll-timeout:20s}") Duration longPollTimeout,
            Clock clock,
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

    @Bean
    public Gauge shardMovesFailedGauge(MeterRegistry registry, ShardMoveWorker moveWorker) {
        return Gauge.builder(
                        "fuseflow.shard.moves.failed",
                        moveWorker,
                        worker -> number(worker.describeMoves().get("failedMoves")))
                .register(registry);
    }

    @Bean
    public Gauge shardMovesActiveGauge(MeterRegistry registry, ShardMoveWorker moveWorker) {
        return Gauge.builder(
                        "fuseflow.shard.moves.active",
                        moveWorker,
                        worker -> number(worker.describeMoves().get("activeMoves")))
                .register(registry);
    }

    @Bean
    public Gauge historyOwnedShardsGauge(MeterRegistry registry, HistoryEngine historyEngine) {
        return Gauge.builder(
                        "fuseflow.history.owned.shards",
                        historyEngine,
                        engine -> engine.ownedShards().size())
                .register(registry);
    }

    private static double number(Object value) {
        return value instanceof Number number ? number.doubleValue() : 0.0;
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
}
