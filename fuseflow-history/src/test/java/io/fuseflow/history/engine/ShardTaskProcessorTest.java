package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskState;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

class ShardTaskProcessorTest {

    @Test
    void unknownTransferTypeIsMarkedFailed() {
        EngineHarness harness = new EngineHarness();
        int shardId = 7;
        ShardTask task =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type("UnknownTransferTask")
                        .namespaceId(harness.namespaceId)
                        .workflowId("wf-bad")
                        .runId(UUID.randomUUID())
                        .visibilityTime(harness.clock.instant())
                        .createdAt(harness.clock.instant())
                        .build();
        long taskId =
                harness.executionStore.appendShardTasks(shardId, List.of(task)).get(0).taskId();

        harness.engine.processShard(shardId);

        ShardTask failed = harness.executionStore.getTask(shardId, taskId);
        assertEquals(ShardTaskState.FAILED, failed.state());
        assertEquals(1, failed.attempt());
    }

    @Test
    void transientFailureRetriesUntilAcceptedWithCappedBackoff() {
        EngineHarness harness = new EngineHarness();
        harness.matching.failEnqueue(true);
        int shardId = 8;
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.TASK_QUEUE, "orders");
        payload.put(HistoryFields.SCHEDULED_EVENT_ID, 2);
        payload.put(HistoryFields.ATTEMPT, 1);
        ShardTask task =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_ADD_WORKFLOW_TASK)
                        .namespaceId(harness.namespaceId)
                        .workflowId("wf-retry")
                        .runId(UUID.randomUUID())
                        .visibilityTime(harness.clock.instant())
                        .payloadJson(Json.write(payload))
                        .createdAt(harness.clock.instant())
                        .build();
        long taskId =
                harness.executionStore.appendShardTasks(shardId, List.of(task)).get(0).taskId();

        harness.engine.processShard(shardId);
        ShardTask afterFirst = harness.executionStore.getTask(shardId, taskId);
        assertEquals(ShardTaskState.READY, afterFirst.state());
        assertEquals(1, afterFirst.attempt());

        // A retry is not ready before its delay elapses.
        harness.engine.processShard(shardId);
        assertEquals(1, harness.executionStore.getTask(shardId, taskId).attempt());

        for (int i = 0; i < 10; i++) {
            harness.clock.advance(Duration.ofSeconds(61));
            harness.engine.processShard(shardId);
        }

        ShardTask retried = harness.executionStore.getTask(shardId, taskId);
        assertEquals(ShardTaskState.READY, retried.state());
        assertTrue(retried.attempt() >= 6);

        // Once the dependency recovers, the next retry succeeds and completes the task.
        harness.matching.failEnqueue(false);
        harness.clock.advance(Duration.ofSeconds(61));
        harness.engine.processShard(shardId);
        assertEquals(ShardTaskState.DONE, harness.executionStore.getTask(shardId, taskId).state());
    }
}
