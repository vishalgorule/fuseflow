package io.fuseflow.internalworker;

import io.fuseflow.internalworker.runtime.BackendAdminClient;
import io.fuseflow.internalworker.runtime.InternalWorkerClient;
import io.fuseflow.internalworker.runtime.InternalWorkerRuntime;
import io.fuseflow.internalworker.runtime.SystemBootstrap;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;

import java.time.Clock;
import java.util.UUID;

/**
 * Wires the stateless internal worker runtime and its gRPC clients.
 */
@Configuration
public class InternalWorkerConfiguration {

    @Bean("internalWorkerClock")
    public Clock internalWorkerClock() {
        return Clock.systemUTC();
    }

    @Bean
    public HealthIndicator workerHealthIndicator(
            org.springframework.beans.factory.ObjectProvider<InternalWorkerRuntime> runtime) {
        return () -> {
            InternalWorkerRuntime worker = runtime.getIfAvailable();
            if (worker == null) {
                return Health.up().withDetail("worker", "disabled").build();
            }
            return worker.isStarted()
                    ? Health.up().withDetail("worker", "started").build()
                    : Health.down().withDetail("worker", "stopped").build();
        };
    }

    @Bean(destroyMethod = "close")
    public InternalWorkerClient internalWorkerClient(
            @Value("${fuseflow.internal-worker.endpoint:localhost:9090}") String endpoint,
            @Value("${fuseflow.internal-worker.inprocess-name:}") String inprocessName,
            @Value("${fuseflow.internal-worker.api-key:}") String apiKey) {
        if (inprocessName != null && !inprocessName.isBlank()) {
            return InternalWorkerClient.inProcess(inprocessName.trim());
        }
        return InternalWorkerClient.connect(endpoint, apiKey);
    }

    @Bean(destroyMethod = "close")
    public BackendAdminClient backendAdminClient(
            @Value("${fuseflow.history.endpoint:localhost:9091}") String historyEndpoint,
            @Value("${fuseflow.matching.endpoint:localhost:9092}") String matchingEndpoint,
            @Value("${fuseflow.internal-worker.inprocess-history-name:}") String historyInProcess,
            @Value("${fuseflow.internal-worker.inprocess-matching-name:}")
                    String matchingInProcess) {
        if (historyInProcess != null
                && !historyInProcess.isBlank()
                && matchingInProcess != null
                && !matchingInProcess.isBlank()) {
            return BackendAdminClient.inProcess(
                    historyInProcess.trim(), matchingInProcess.trim());
        }
        return BackendAdminClient.connect(historyEndpoint, matchingEndpoint);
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
            BackendAdminClient backendAdminClient,
            @Qualifier("internalWorkerClock") Clock clock,
            @Qualifier("internalWorkerIdentity") String identity) {
        return new InternalWorkerRuntime(
                internalWorkerClient, backendAdminClient, clock, identity);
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
            InternalWorkerClient internalWorkerClient,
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
                internalWorkerClient,
                identity,
                rebalanceIntervalMs,
                heartbeatTtlMs,
                maxShardReleases,
                maxPartitionReleases);
    }
}
