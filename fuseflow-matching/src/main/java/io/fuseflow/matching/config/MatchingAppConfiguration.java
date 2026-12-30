package io.fuseflow.matching.config;

import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.matching.engine.MatchingRuntime;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.migration.SchemaReadiness;
import io.fuseflow.persistence.postgres.PostgresTaskStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;

/**
 * Wires the standalone matching service to the Postgres task and metadata stores.
 */
@Configuration
public class MatchingAppConfiguration {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public HealthIndicator schemaHealthIndicator(DataSource dataSource, MatchingRuntime matchingRuntime) {
        return () -> {
            boolean schemaReady = SchemaReadiness.isReady(dataSource);
            boolean runtimeReady = matchingRuntime.isStarted();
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
    public MetadataStore metadataStore(DataSource dataSource) {
        return new PostgresMetadataStore(dataSource);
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
            @Value("${fuseflow.matching.workflow-delivery-lease:15s}") Duration workflowDeliveryLease,
            @Value("${fuseflow.matching.activity-delivery-lease:305s}") Duration activityDeliveryLease,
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

    @Bean(initMethod = "start", destroyMethod = "close")
    public MatchingRuntime matchingRuntime(
            MatchingEngine engine,
            @Value("${fuseflow.matching.tick-interval:1s}") Duration tickInterval,
            @Value("${fuseflow.matching.renew-interval:5s}") Duration renewInterval,
            @Value("${fuseflow.matching.claim-interval:2s}") Duration claimInterval) {
        return new MatchingRuntime(engine, tickInterval, renewInterval, claimInterval);
    }

    @Bean
    public MeterBinder matchingMetrics(MatchingRuntime runtime) {
        return registry -> {
            for (String name :
                    java.util.List.of(
                            "workflow_tasks_enqueued",
                            "activity_tasks_enqueued",
                            "query_tasks_enqueued",
                            "workflow_tasks_dispatched",
                            "activity_tasks_dispatched",
                            "query_tasks_dispatched",
                            "tasks_acked",
                            "sticky_partitions_expired",
                            "no_poller_alerts")) {
                Gauge.builder(
                                "fuseflow.matching." + name,
                                runtime,
                                value -> value.metrics().getOrDefault(name, 0L))
                        .register(registry);
            }
        };
    }
}
