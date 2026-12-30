package io.fuseflow.api.config;

import io.fuseflow.api.auth.crypto.JwtService;
import io.fuseflow.api.auth.crypto.PasswordHasher;
import io.fuseflow.api.client.GrpcHistoryClient;
import io.fuseflow.api.client.GrpcMatchingClient;
import io.fuseflow.api.client.HistoryClient;
import io.fuseflow.api.client.MatchingClient;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.migration.SchemaReadiness;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.routing.ClusterBootstrap;
import io.fuseflow.persistence.routing.ClusterPreset;
import io.fuseflow.persistence.routing.ExecutionGroupEndpoints;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.model.ShardGroup;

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
import java.time.Instant;
import java.util.List;

/**
 * Wires API metadata access and gRPC clients to history and matching. The API owns namespaces,
 * search attributes, schedules, and API metadata; workflow state and task queues live in their
 * own services.
 */
@Configuration
public class ApiConfiguration {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public HealthIndicator schemaHealthIndicator(DataSource dataSource) {
        return () ->
                SchemaReadiness.isReady(dataSource)
                        ? Health.up()
                                .withDetail(
                                        "schemaVersion", SchemaReadiness.EXPECTED_SCHEMA_VERSION)
                                .build()
                        : Health.down()
                                .withDetail(
                                        "schemaVersion",
                                        "expected " + SchemaReadiness.EXPECTED_SCHEMA_VERSION)
                                .build();
    }

    @Bean
    public ShardMap shardMap(
            @Value("${fuseflow.shard-count:4096}") int shardCount,
            @Value("${fuseflow.cluster.preset:}") String preset) {
        ClusterPreset parsed = ClusterPreset.parse(preset);
        return new ShardMap(parsed == null ? shardCount : parsed.shardCount());
    }

    @Bean
    public PasswordHasher passwordHasher() {
        return new PasswordHasher();
    }

    @Bean
    public JwtService jwtService(
            @Value("${fuseflow.auth.jwt-secret:fuseflow-local-dev-jwt-secret-change-before-production}")
                    String secret,
            @Value("${fuseflow.auth.session-ttl:15m}") Duration sessionTtl,
            Clock clock) {
        return new JwtService(secret, sessionTtl, clock);
    }

    @Bean
    public MetadataStore metadataStore(
            DataSource dataSource,
            ShardMap shardMap,
            @Value("${fuseflow.migrate-on-start:false}") boolean migrateOnStart,
            @Value("${fuseflow.bootstrap-topology-on-start:true}") boolean bootstrapTopologyOnStart,
            @Value("${fuseflow.execution.group-id:exec-1}") String groupId,
            @Value("${fuseflow.execution.groups:}") String groupEndpoints,
            @Value("${fuseflow.cluster.preset:}") String preset,
            @Value("${spring.datasource.url:local}") String endpoint,
            Clock clock) {
        if (migrateOnStart) {
            PersistenceMigrations.migrateAndVerify(dataSource);
        }
        PostgresMetadataStore metadataStore = new PostgresMetadataStore(dataSource);
        if (bootstrapTopologyOnStart) {
            Instant now = clock.instant();
            ClusterPreset parsedPreset = ClusterPreset.parse(preset);
            List<ShardGroup> groups = new java.util.ArrayList<>();
            if (groupEndpoints == null || groupEndpoints.isBlank()) {
                if (parsedPreset != null) {
                    for (String id : parsedPreset.defaultGroupIds()) {
                        groups.add(
                                new ShardGroup(
                                        id,
                                        endpoint,
                                        ShardRing.DEFAULT_WEIGHT,
                                        ShardGroup.Status.ACTIVE,
                                        now));
                    }
                } else {
                    groups.add(
                            new ShardGroup(
                                    groupId,
                                    endpoint,
                                    ShardRing.DEFAULT_WEIGHT,
                                    ShardGroup.Status.ACTIVE,
                                    now));
                }
            } else {
                for (ExecutionGroupEndpoints.GroupEndpoint group :
                        ExecutionGroupEndpoints.parse(groupEndpoints, groupId, endpoint)) {
                    groups.add(
                            new ShardGroup(
                                    group.groupId(),
                                    group.jdbcUrl(),
                                    ShardRing.DEFAULT_WEIGHT,
                                    ShardGroup.Status.ACTIVE,
                                    now));
                }
            }
            ClusterBootstrap.ensureInitialized(
                    metadataStore, shardMap.shardCount(), groups, now);
        }
        return metadataStore;
    }

    @Bean(destroyMethod = "close")
    public HistoryClient historyClient(
            @Value("${fuseflow.history.endpoint:localhost:9091}") String endpoint,
            @Value("${fuseflow.history.inprocess-name:}") String inprocessName,
            @Value("${fuseflow.history.rpc-timeout:30s}") Duration rpcTimeout) {
        ManagedChannel channel = channel(endpoint, inprocessName);
        return new GrpcHistoryClient(channel, rpcTimeout);
    }

    @Bean(destroyMethod = "close")
    public MatchingClient matchingClient(
            @Value("${fuseflow.matching.endpoint:localhost:9092}") String endpoint,
            @Value("${fuseflow.matching.inprocess-name:}") String inprocessName,
            @Value("${fuseflow.matching.rpc-timeout:30s}") Duration rpcTimeout) {
        ManagedChannel channel = channel(endpoint, inprocessName);
        return new GrpcMatchingClient(channel, rpcTimeout);
    }

    private static ManagedChannel channel(String endpoint, String inprocessName) {
        if (inprocessName != null && !inprocessName.isBlank()) {
            return InProcessChannelBuilder.forName(inprocessName.trim()).directExecutor().build();
        }
        return NettyChannelBuilder.forTarget(endpoint).usePlaintext().build();
    }
}
