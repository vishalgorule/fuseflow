package io.fuseflow.internalworker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.internalworker.rebalance.RebalanceActivityImpl;
import io.fuseflow.internalworker.runtime.BackendAdminClient;
import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardState;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Rebalance activity coverage: target assignment over live nodes, rate-limited releases for
 * history shards and matching partitions.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        classes = {io.fuseflow.api.App.class, InternalWorkerConfiguration.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m5-rebalance",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m5-rebalance-history",
                "fuseflow.matching.inprocess-name=fuseflow-m5-rebalance-matching",
                "fuseflow.history.node-id=m5-rebalance-a",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.matching.node-id=m5-match-a",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms",
                "fuseflow.matching.default-partition-count=6",
                "fuseflow.internal-worker.inprocess-name=fuseflow-m5-rebalance",
                "fuseflow.internal-worker.inprocess-history-name=fuseflow-m5-rebalance-history",
                "fuseflow.internal-worker.inprocess-matching-name=fuseflow-m5-rebalance-matching",
                "fuseflow.internal-worker.runtime-enabled=false",
                "fuseflow.internal-worker.bootstrap-enabled=false"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M5RebalanceActivityTest {

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Autowired MetadataStore metadataStore;
    @Autowired ExecutionStore executionStore;
    @Autowired TaskStore taskStore;
    @Autowired Clock clock;
    @Autowired BackendAdminClient adminClient;
    @Autowired MatchingEngine matchingEngine;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("fuseflow.migrate-on-start", () -> "true");
        registry.add("fuseflow.shard-count", () -> "256");
    }

    @Test
    void releasesMisplacedShardsAndPartitionsWithinLimits() {
        Instant now = clock.instant();
        metadataStore.upsertNode(
                new ServiceNode(
                        "m5-rebalance-a",
                        ServiceNode.NodeRole.HISTORY,
                        "m5-rebalance-a",
                        now,
                        null));
        metadataStore.upsertNode(
                new ServiceNode(
                        "m5-rebalance-b",
                        ServiceNode.NodeRole.HISTORY,
                        "m5-rebalance-b",
                        now,
                        null));
        metadataStore.upsertNode(
                new ServiceNode(
                        "m5-match-a",
                        ServiceNode.NodeRole.MATCHING,
                        "m5-match-a",
                        now,
                        null));
        metadataStore.upsertNode(
                new ServiceNode(
                        "m5-match-b",
                        ServiceNode.NodeRole.MATCHING,
                        "m5-match-b",
                        now,
                        null));
        ShardState shard0 = executionStore.claimShard(0, "m5-rebalance-a", Duration.ofSeconds(30));
        ShardState shard1 = executionStore.claimShard(1, "m5-rebalance-a", Duration.ofSeconds(30));
        assertEquals("m5-rebalance-a", shard0.ownerId());
        assertEquals("m5-rebalance-a", shard1.ownerId());

        UUID namespaceId = UUID.randomUUID();
        metadataStore.createNamespace(
                Namespace.builder()
                        .namespaceId(namespaceId)
                        .name("m5-rebalance-ns")
                        .status(Namespace.NamespaceStatus.REGISTERED)
                        .retentionDays(30)
                        .build());
        Partition p0 =
                taskStore.claimPartition(
                        namespaceId, "rebq", "normal:0", "m5-match-a", Duration.ofSeconds(30));
        Partition p1 =
                taskStore.claimPartition(
                        namespaceId, "rebq", "normal:1", "m5-match-a", Duration.ofSeconds(30));
        assertEquals("m5-match-a", p0.ownerId());
        assertEquals("m5-match-a", p1.ownerId());

        RebalanceActivityImpl activity = new RebalanceActivityImpl(adminClient);
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("heartbeatTtlMs", 60_000L);
        input.put("maxShardReleases", 16);
        input.put("maxPartitionReleases", 100);
        Map<String, Object> result = activity.rebalance(input);
        assertTrue(((Number) result.get("releasedShards")).intValue() >= 1, result.toString());
        assertTrue(
                ((Number) result.get("releasedPartitions")).intValue() >= 1, result.toString());
        assertNull(executionStore.getShardState(1).ownerId());
        assertNull(taskStore.getPartition(namespaceId, "rebq", "normal:1").ownerId());

        ShardState shard2 = executionStore.claimShard(2, "m5-rebalance-a", Duration.ofSeconds(30));
        ShardState shard3 = executionStore.claimShard(3, "m5-rebalance-a", Duration.ofSeconds(30));
        assertEquals("m5-rebalance-a", shard2.ownerId());
        assertEquals("m5-rebalance-a", shard3.ownerId());
        Map<String, Object> limited = new LinkedHashMap<>();
        limited.put("heartbeatTtlMs", 60_000L);
        limited.put("maxShardReleases", 1);
        limited.put("maxPartitionReleases", 0);
        Map<String, Object> limitedResult = activity.rebalance(limited);
        assertEquals(1, ((Number) limitedResult.get("releasedShards")).intValue());
        assertEquals(0, ((Number) limitedResult.get("releasedPartitions")).intValue());

        matchingEngine.updateRateLimit(namespaceId, "cfg-queue", 10);
        assertEquals(
                6, matchingEngine.getTaskQueue(namespaceId, "cfg-queue").partitionCount());

        try (BackendAdminClient unavailable =
                BackendAdminClient.inProcess(
                        "missing-history-server", "missing-matching-server")) {
            HistoryException failure =
                    assertThrows(
                            HistoryException.class,
                            () -> unavailable.rebalance(Map.of("heartbeatTtlMs", 60_000L)));
            assertEquals(HistoryException.Code.UNAVAILABLE, failure.code());
        }
    }
}
