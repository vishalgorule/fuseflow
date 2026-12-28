package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.matching.WorkflowTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.postgres.PostgresTaskStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.Namespace;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * Verifies the matching partition capacity limit and that a second matching node can still own
 * its own partition.
 */
@Testcontainers(disabledWithoutDocker = true)
class M7MatchingCapacityTest {

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    private static TaskStore taskStore;
    private static MetadataStore metadataStore;

    @BeforeAll
    static void setUp() {
        PGSimpleDataSource source = new PGSimpleDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        DataSource dataSource = source;
        PersistenceMigrations.migrateAndVerify(dataSource);
        taskStore = new PostgresTaskStore(dataSource);
        metadataStore = new PostgresMetadataStore(dataSource);
    }

    @Test
    void capacityStopsOneNodeFromOwningMorePartitions() {
        Namespace namespace =
                metadataStore.createNamespace(
                        Namespace.builder()
                                .namespaceId(UUID.randomUUID())
                                .name("m7-capacity-" + System.nanoTime())
                                .status(Namespace.NamespaceStatus.REGISTERED)
                                .retentionDays(30)
                                .taskQueueRateLimitOps(0)
                                .version(0)
                                .createdAt(Instant.now())
                                .updatedAt(Instant.now())
                                .build());
        MatchingEngine nodeA = engine("capacity-a");
        MatchingEngine nodeB = engine("capacity-b");

        String firstWorkflow = "wf-cap-1";
        nodeA.enqueueWorkflowTask(task(namespace, "cap-q1", firstWorkflow));
        int firstPartition = Math.floorMod(firstWorkflow.hashCode(), 4);
        PollWorkflowTaskRequest firstPoll =
                pollRequest(namespace, "cap-q1", "cap-worker-a", firstPartition);
        assertTrue(nodeA.pollWorkflowTask(firstPoll).isPresent());

        String secondWorkflow = "wf-cap-2";
        assertThrows(
                StoreException.ResourceExhausted.class,
                () ->
                        nodeA.enqueueWorkflowTask(
                                task(namespace, "cap-q2", secondWorkflow)));
        nodeB.enqueueWorkflowTask(task(namespace, "cap-q2", secondWorkflow));
        int secondPartition = Math.floorMod(secondWorkflow.hashCode(), 4);
        PollWorkflowTaskRequest nodeBPoll =
                pollRequest(namespace, "cap-q2", "cap-worker-b", secondPartition);
        assertTrue(nodeB.pollWorkflowTask(nodeBPoll).isPresent());
        PollWorkflowTaskRequest freePoll =
                pollRequest(namespace, "cap-q3", "cap-worker-a", 0);
        assertTrue(nodeA.pollWorkflowTask(freePoll).isEmpty());
    }

    private static MatchingEngine engine(String nodeId) {
        return new MatchingEngine(
                taskStore,
                metadataStore,
                Clock.systemUTC(),
                nodeId,
                nodeId + ":1234",
                Duration.ofSeconds(20),
                Duration.ofMillis(10),
                Duration.ofSeconds(15),
                Duration.ofSeconds(305),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                100_000,
                4,
                1);
    }

    private static WorkflowTaskRequest task(Namespace namespace, String queue, String workflowId) {
        return new WorkflowTaskRequest(
                namespace.namespaceId(),
                queue,
                workflowId,
                UUID.randomUUID(),
                2,
                1);
    }

    private static PollWorkflowTaskRequest pollRequest(
            Namespace namespace, String queue, String identity, int partition) {
        return new PollWorkflowTaskRequest(
                namespace.namespaceId(),
                queue,
                partition,
                identity,
                null,
                null,
                false,
                Duration.ZERO);
    }
}
