package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.history.model.PolledActivityTask;
import io.fuseflow.history.model.PolledWorkflowTask;
import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.WorkflowCommand;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest.ConflictPolicy;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class WorkflowEngineTest {

    @Test
    void activityCompletionDuringOpenWorkflowTaskSchedulesNewWorkflowTask() {
        EngineHarness harness = new EngineHarness();
        harness.start("wf-race", "orders");
        harness.processShardTasks();

        PolledWorkflowTask firstTask =
                harness
                        .engine
                        .pollWorkflowTask(harness.namespaceId, "orders", "worker-1", Duration.ZERO)
                        .orElseThrow();
        harness.engine.respondWorkflowTaskCompleted(
                firstTask.taskToken(),
                List.of(scheduleActivity("act-a"), scheduleActivity("act-b")),
                "worker-1");
        harness.processShardTasks();

        PolledActivityTask activityA =
                harness
                        .engine
                        .pollActivityTask(harness.namespaceId, "orders", "worker-1", Duration.ZERO)
                        .orElseThrow();
        assertEquals("act-a", activityA.activityId());
        harness.engine.respondActivityTaskCompleted(activityA.taskToken(), Map.of("ok", true));
        harness.processShardTasks();

        PolledWorkflowTask openTask =
                harness
                        .engine
                        .pollWorkflowTask(harness.namespaceId, "orders", "worker-1", Duration.ZERO)
                        .orElseThrow();

        // Activity B completes while openTask is started and has not responded yet.
        PolledActivityTask activityB =
                harness
                        .engine
                        .pollActivityTask(harness.namespaceId, "orders", "worker-1", Duration.ZERO)
                        .orElseThrow();
        assertEquals("act-b", activityB.activityId());
        harness.engine.respondActivityTaskCompleted(activityB.taskToken(), Map.of("ok", true));
        harness.processShardTasks();

        // The response completes the open task with no commands. The buffered activity completion
        // must still produce a new workflow task.
        harness.engine.respondWorkflowTaskCompleted(openTask.taskToken(), List.of(), "worker-1");
        harness.processShardTasks();

        Optional<PolledWorkflowTask> nextTask =
                harness.engine.pollWorkflowTask(
                        harness.namespaceId, "orders", "worker-1", Duration.ZERO);
        assertTrue(
                nextTask.isPresent(),
                "A new workflow task must be scheduled for events that arrived after the token was issued");
    }

    @Test
    void startWritesReplicationTaskWithHistoryBatch() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started = harness.start("wf-replication", "orders");

        List<ShardTask> replicationTasks =
                harness.executionStore.tasks().stream()
                        .filter(task -> task.kind() == ShardTaskKind.REPLICATION)
                        .toList();
        assertEquals(1, replicationTasks.size());
        ShardTask task = replicationTasks.get(0);
        assertEquals(started.runId(), task.runId());
        assertEquals(EventTypes.SHARD_TASK_REPLICATION_RECORD, task.type());
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> events =
                (List<Map<String, Object>>) payload.get(HistoryFields.EVENTS);
        assertEquals(2, events.size());
        assertEquals(EventTypes.WORKFLOW_EXECUTION_STARTED, events.get(0).get("eventType"));
        assertEquals(EventTypes.WORKFLOW_TASK_SCHEDULED, events.get(1).get("eventType"));
    }

    @Test
    void duplicateRequestIdReturnsExistingRun() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowRequest request =
                StartWorkflowRequest.builder()
                        .namespaceId(harness.namespaceId)
                        .workflowId("wf-dedupe")
                        .workflowType("TestWorkflow")
                        .taskQueue("orders")
                        .requestId("req-1")
                        .build();

        StartWorkflowResult first = harness.start(request);
        StartWorkflowResult second = harness.start(request);

        assertTrue(first.started());
        assertFalse(second.started());
        assertEquals(first.runId(), second.runId());
        assertEquals(
                WorkflowStatus.RUNNING,
                harness
                        .executionStore
                        .getCurrentExecution(harness.shardIdFor("wf-dedupe"), harness.namespaceId, "wf-dedupe")
                        .status());
    }

    @Test
    void startedWorkflowTaskTimeIsStoredInSnapshot() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started = harness.start("wf-snapshot", "orders");
        harness.processShardTasks();

        PolledWorkflowTask task =
                harness
                        .engine
                        .pollWorkflowTask(harness.namespaceId, "orders", "worker-1", Duration.ZERO)
                        .orElseThrow();
        assertEquals(harness.clock.instant(), task.startedTime());

        ExecutionLoad load =
                harness
                        .executionStore
                        .loadExecution(
                                harness.shardIdFor("wf-snapshot"),
                                harness.namespaceId,
                                "wf-snapshot",
                                started.runId());
        WorkflowState restored = WorkflowState.from(load);
        WorkflowState.OpenWorkflowTask open = restored.openWorkflowTask();
        assertNotNull(open);
        assertTrue(open.started());
        assertEquals(harness.clock.instant(), open.startedTime());
    }

    @Test
    void terminateExistingConflictClosesCurrentRunWithCloseEventAndTasks() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult first = harness.start("wf-conflict", "orders");
        harness.processShardTasks();

        StartWorkflowResult second =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-conflict")
                                .workflowType("TestWorkflow")
                                .taskQueue("orders")
                                .conflictPolicy(ConflictPolicy.TERMINATE_EXISTING)
                                .identity("starter")
                                .build());

        assertTrue(first.started());
        assertTrue(second.started());
        assertNotEquals(first.runId(), second.runId());
        int shardId = harness.shardIdFor("wf-conflict");
        assertEquals(
                second.runId(),
                harness.executionStore
                        .getCurrentExecution(shardId, harness.namespaceId, "wf-conflict")
                        .runId());
        ExecutionLoad oldRun =
                harness.executionStore.loadExecution(
                        shardId, harness.namespaceId, "wf-conflict", first.runId());
        assertEquals(WorkflowStatus.TERMINATED, oldRun.execution().status());
        assertEquals(4L, oldRun.execution().nextEventId());
        List<HistoryEvent> history =
                harness.executionStore.getHistory(
                        shardId, harness.namespaceId, "wf-conflict", first.runId(), 1, 10, 10_000);
        assertEquals(3, history.size());
        assertEquals(EventTypes.WORKFLOW_EXECUTION_TERMINATED, history.get(2).eventType());
        assertTrue(
                harness.executionStore.tasks().stream()
                        .anyMatch(
                                task ->
                                        task.runId().equals(first.runId())
                                                && task.kind() == ShardTaskKind.VISIBILITY
                                                && task.dedupeKey() != null
                                                && task.dedupeKey().contains(":close:")));
        assertTrue(
                harness.executionStore.tasks().stream()
                        .anyMatch(
                                task ->
                                        task.runId().equals(first.runId())
                                                && task.kind() == ShardTaskKind.REPLICATION));
    }

    private static WorkflowCommand scheduleActivity(String activityId) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put(HistoryFields.ACTIVITY_ID, activityId);
        attributes.put(HistoryFields.ACTIVITY_TYPE, "TestActivity");
        return WorkflowCommand.of(WorkflowCommands.SCHEDULE_ACTIVITY_TASK, attributes);
    }
}
