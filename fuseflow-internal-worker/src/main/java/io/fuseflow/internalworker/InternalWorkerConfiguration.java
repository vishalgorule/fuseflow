package io.fuseflow.internalworker;

import io.fuseflow.internalworker.runtime.InternalWorkerClient;
import io.fuseflow.internalworker.runtime.InternalWorkerRuntime;
import io.fuseflow.internalworker.runtime.SystemBootstrap;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;

import java.time.Clock;
import java.util.UUID;

/**
 * Wires the internal worker runtime, gRPC client, and system bootstrap. Store beans come from the
 * standalone configuration in the service or from the API process in integration tests.
 */
@Configuration
public class InternalWorkerConfiguration {

    @Bean(destroyMethod = "close")
    public InternalWorkerClient internalWorkerClient(
            @Value("${fuseflow.internal-worker.endpoint:localhost:9090}") String endpoint,
            @Value("${fuseflow.internal-worker.inprocess-name:}") String inprocessName) {
        if (inprocessName != null && !inprocessName.isBlank()) {
            return InternalWorkerClient.inProcess(inprocessName.trim());
        }
        return InternalWorkerClient.connect(endpoint);
    }

    @Bean("internalWorkerIdentity")
    public String internalWorkerIdentity(
            @Value("${fuseflow.internal-worker.identity:}") String configured) {
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        return "fuseflow-internal-worker-" + UUID.randomUUID();
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(
            prefix = "fuseflow.internal-worker",
            name = "runtime-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public InternalWorkerRuntime internalWorkerRuntime(
            InternalWorkerClient internalWorkerClient,
            MetadataStore metadataStore,
            ExecutionStore executionStore,
            TaskStore taskStore,
            Clock clock,
            @Qualifier("internalWorkerIdentity") String identity) {
        return new InternalWorkerRuntime(
                internalWorkerClient,
                metadataStore,
                executionStore,
                taskStore,
                clock,
                identity);
    }

    @Bean
    @Order(10)
    @ConditionalOnProperty(
            prefix = "fuseflow.internal-worker",
            name = "runtime-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public ApplicationRunner internalWorkerRuntimeStarter(InternalWorkerRuntime runtime) {
        return args -> runtime.start();
    }

    @Bean
    @Order(0)
    @ConditionalOnProperty(
            prefix = "fuseflow.internal-worker",
            name = "bootstrap-enabled",
            havingValue = "true",
            matchIfMissing = true)
    public ApplicationRunner internalWorkerSystemBootstrap(
            MetadataStore metadataStore,
            InternalWorkerClient internalWorkerClient,
            Clock clock,
            @Qualifier("internalWorkerIdentity") String identity,
            @Value("${fuseflow.internal-worker.rebalance.interval-ms:30000}")
                    long rebalanceIntervalMs,
            @Value("${fuseflow.internal-worker.rebalance.heartbeat-ttl-ms:20000}")
                    long heartbeatTtlMs,
            @Value("${fuseflow.internal-worker.rebalance.max-shard-releases:16}")
                    int maxShardReleases,
            @Value("${fuseflow.internal-worker.rebalance.max-partition-releases:100}")
                    int maxPartitionReleases) {
        return new SystemBootstrap(
                metadataStore,
                internalWorkerClient,
                clock,
                identity,
                rebalanceIntervalMs,
                heartbeatTtlMs,
                maxShardReleases,
                maxPartitionReleases);
    }
}
