package io.fuseflow.api.config;

import io.fuseflow.api.auth.JwtService;
import io.fuseflow.api.auth.PasswordHasher;
import io.fuseflow.api.client.GrpcHistoryClient;
import io.fuseflow.api.client.GrpcMatchingClient;
import io.fuseflow.api.client.HistoryClient;
import io.fuseflow.api.client.MatchingClient;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.routing.ClusterBootstrap;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.model.ShardGroup;

import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

import org.springframework.beans.factory.annotation.Value;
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
    public ShardMap shardMap(@Value("${fuseflow.shard-count:4096}") int shardCount) {
        return new ShardMap(shardCount);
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
