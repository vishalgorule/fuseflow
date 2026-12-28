package io.fuseflow.persistence.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.migration.PersistenceMigrations;
import io.fuseflow.persistence.postgres.PostgresExecutionStore;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CreateExecutionResult.CreateOutcome;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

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
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Verifies the M7 shard move state machine with two real Postgres execution shard groups:
 * planning, fencing, copy, checksum verify, flip, crash resume, stale writer fencing, and
 * old-row cleanup with request-id records moved with the shard.
 */
@Testcontainers(disabledWithoutDocker = true)
class ShardMoveWorkerTest {

    @Container
    static final PostgreSQLContainer PRIMARY =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Container
    static final PostgreSQLContainer SECOND =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    private static final int SHARD_COUNT = 32;

    private static DataSource primarySource;
    private static DataSource secondSource;
    private static MetadataStore metadataStore;
    private static ExecutionStore exec1;
    private static ExecutionStore exec2;

    @BeforeAll
    static void setUp() {
        primarySource = dataSource(PRIMARY);
        secondSource = dataSource(SECOND);
        PersistenceMigrations.migrateAndVerify(primarySource);
        PersistenceMigrations.migrateAndVerify(secondSource);
        metadataStore = new PostgresMetadataStore(primarySource);
        exec1 = new PostgresExecutionStore(primarySource);
        exec2 = new PostgresExecutionStore(secondSource);
    }

    private static DataSource dataSource(PostgreSQLContainer container) {
        PGSimpleDataSource source = new PGSimpleDataSource();
        source.setUrl(container.getJdbcUrl());
        source.setUser(container.getUsername());
        source.setPassword(container.getPassword());
        return source;
    }

    @Test
    void addGroupPlanAndMoveSurvivesWorkerCrash() {
        Clock clock = Clock.systemUTC();
        Instant createdAt = clock.instant();
        ClusterBootstrap.ensureInitialized(
                metadataStore,
                SHARD_COUNT,
                List.of(
                        new ShardGroup(
                                "exec-1",
                                PRIMARY.getJdbcUrl(),
                                ShardRing.DEFAULT_WEIGHT,
                                ShardGroup.Status.ACTIVE,
                                createdAt)),
                createdAt);

        ShardPlanner planner = new ShardPlanner(metadataStore, clock);
        planner.addShardGroup("exec-2", SECOND.getJdbcUrl(), ShardRing.DEFAULT_WEIGHT);
        assertEquals(2L, metadataStore.getClusterMetadata().ringVersion());

        ShardRing ring = new ShardRing(metadataStore.listShardGroups());
        Map<Integer, String> target = ring.plan(SHARD_COUNT);
        int movedShard = target.entrySet().stream()
                .filter(entry -> entry.getValue().equals("exec-2"))
                .map(Map.Entry::getKey)
                .sorted()
                .findFirst()
                .orElseThrow();

        UUID namespaceId = UUID.randomUUID();
        String workflowId = "wf-move-" + movedShard;
        UUID runId = UUID.randomUUID();
        ShardTask task = ShardTask.builder()
                .shardId(movedShard)
                .kind(ShardTaskKind.VISIBILITY)
                .type("UpsertStarted")
                .namespaceId(namespaceId)
                .workflowId(workflowId)
                .runId(runId)
                .visibilityTime(createdAt)
                .payloadJson("{}")
                .build();
        ShardState initial = exec1.claimShard(movedShard, "history-old", Duration.ofSeconds(20));
        assertNotNull(initial);
        CreateExecutionResult created = exec1.createExecution(
                CreateExecutionRequest.builder()
                        .shardId(movedShard)
                        .rangeId(initial.rangeId())
                        .namespaceId(namespaceId)
                        .workflowId(workflowId)
                        .runId(runId)
                        .requestId("req-" + movedShard)
                        .workflowType("OrderWorkflow")
                        .taskQueue("orders")
                        .startTime(createdAt)
                        .events(List.of(new HistoryEvent(1, createdAt, "WorkflowExecutionStarted", "{}")))
                        .tasks(List.of(task))
                        .build());
        assertEquals(CreateOutcome.CREATED, created.outcome());

        ShardMoveWorker planningWorker =
                new ShardMoveWorker(
                        metadataStore,
                        Map.of("exec-1", exec1, "exec-2", exec2),
                        clock,
                        Duration.ofHours(1),
                        8);
        ShardPlanner.PlanResult plan = planningWorker.planRebalance();
        assertEquals(SHARD_COUNT, plan.shardCount());
        assertTrue(plan.movedShards() > 0);
        assertEquals(plan.movedShards(), plan.moves().size());
        ShardPlacement planned = metadataStore.getShardPlacement(movedShard);
        assertEquals(ShardPlacement.Status.MOVING, planned.status());
        assertEquals(2L, planned.version());

        // Planned moves wait for StartMove.
        assertEquals(0, planningWorker.processPending(8));
        List<ShardMove> started =
                planningWorker.startMoves(movedShard, 0, false);
        assertEquals(1, started.size());
        assertEquals(ShardMove.State.FENCING, started.get(0).state());

        UUID targetMoveId = started.get(0).moveId();
        assertEquals(1, planningWorker.processPending(8));
        ShardMove fenced = metadataStore.getShardMove(targetMoveId);
        assertEquals(ShardMove.State.COPYING, fenced.state());
        ShardState fencedState = exec1.getShardState(movedShard);
        assertNull(fencedState.ownerId());
        assertTrue(fencedState.rangeId() > initial.rangeId());

        // The old owner's range token is fenced on the old group.
        ExecutionUpdateRequest stale =
                ExecutionUpdateRequest.builder()
                        .shardId(movedShard)
                        .rangeId(initial.rangeId())
                        .namespaceId(namespaceId)
                        .workflowId(workflowId)
                        .runId(runId)
                        .expectedNextEventId(2)
                        .expectedRecordVersion(0)
                        .events(
                                List.of(
                                        new HistoryEvent(
                                                2,
                                                createdAt,
                                                "WorkflowTaskScheduled",
                                                "{}")))
                        .build();
        assertThrows(StoreException.Fenced.class, () -> exec1.updateExecution(stale));

        // Simulate a worker crash after copy by making a new worker and resuming.
        ShardMoveWorker resumedWorker =
                new ShardMoveWorker(
                        metadataStore,
                        Map.of("exec-1", exec1, "exec-2", exec2),
                        clock,
                        Duration.ofHours(1),
                        8);
        assertEquals(1, resumedWorker.processPending(8));
        ShardMove copied = metadataStore.getShardMove(targetMoveId);
        assertEquals(ShardMove.State.VERIFYING, copied.state());
        assertNotNull(exec2.getShardState(movedShard));
        assertNotNull(exec2.getCurrentExecution(movedShard, namespaceId, workflowId));

        // Crash again before verify/flip; a fresh worker finishes the copy and flips placement.
        ShardMoveWorker verifyWorker =
                new ShardMoveWorker(
                        metadataStore,
                        Map.of("exec-1", exec1, "exec-2", exec2),
                        clock,
                        Duration.ofHours(1),
                        8);
        assertEquals(1, verifyWorker.processPending(8));
        ShardMove flipped = metadataStore.getShardMove(targetMoveId);
        assertEquals(ShardMove.State.FLIPPED, flipped.state());
        ShardPlacement active = metadataStore.getShardPlacement(movedShard);
        assertEquals("exec-2", active.groupId());
        assertEquals(ShardPlacement.Status.ACTIVE, active.status());
        assertEquals(2L, active.version());
        ShardState newState = exec2.getShardState(movedShard);
        assertTrue(newState.rangeId() > fencedState.rangeId());
        // Old rows remain during the safety window.
        assertNotNull(exec1.getShardState(movedShard));

        ShardMoveWorker cleanupWorker =
                new ShardMoveWorker(
                        metadataStore,
                        Map.of("exec-1", exec1, "exec-2", exec2),
                        clock,
                        Duration.ZERO,
                        8);
        assertEquals(1, cleanupWorker.processPending(8));
        ShardMove done = metadataStore.getShardMove(targetMoveId);
        assertEquals(ShardMove.State.DONE, done.state());
        assertNotNull(done.finishedAt());
        assertNull(exec1.getShardState(movedShard));
        assertFalse(cleanupWorker.hasActiveMoves());
        // Request-id dedupe record moved with the shard and was removed from the old group.
        assertNotNull(exec2.getCurrentExecution(movedShard, namespaceId, workflowId));
        assertNotNull(
                new PostgresMetadataStore(secondSource)
                        .getRequestIdRecord(namespaceId, workflowId, "req-" + movedShard));
        assertNull(
                new PostgresMetadataStore(primarySource)
                        .getRequestIdRecord(namespaceId, workflowId, "req-" + movedShard));
    }
}
