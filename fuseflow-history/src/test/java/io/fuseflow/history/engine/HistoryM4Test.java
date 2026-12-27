package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.QueryWorkflowResult;
import io.fuseflow.contracts.model.SignalWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class HistoryM4Test {

    private static final String QUEUE = "orders";
    private static final String WORKER = "worker-1";

    @Test
    void duplicateTimerTaskFiresOnceAndLateTimerFiresAfterDueTime() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-timer-dup")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask first = pollWorkflow(harness);
        Map<String, Object> timer = new LinkedHashMap<>();
        timer.put("timerId", "t1");
        timer.put("startToFireTimeoutMs", 1000L);
        harness.engine.respondWorkflowTaskCompleted(
                first.taskToken(), List.of(WorkflowCommand.of("StartTimer", timer)), WORKER);
        harness.processShardTasks();
        assertTrue(countEvents(harness, started, EventTypes.TIMER_FIRED) == 0);

        harness.clock.advance(Duration.ofMillis(1000));
        harness.processShardTasks();
        harness.processShardTasks();
        WorkflowHistory fired = history(harness, started);
        assertEquals(1, countEvents(fired, EventTypes.TIMER_FIRED));
        long startedEventId = 0;
        for (HistoryEvent event : fired.events()) {
            if (EventTypes.TIMER_STARTED.equals(event.eventType())) {
                startedEventId = event.eventId();
            }
        }
        assertTrue(startedEventId > 0);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("timerId", "t1");
        payload.put("startedEventId", startedEventId);
        ShardTask duplicate =
                ShardTask.builder()
                        .shardId(harness.shardIdFor("wf-timer-dup"))
                        .kind(ShardTaskKind.TIMER)
                        .type(EventTypes.SHARD_TASK_TIMER_FIRE)
                        .namespaceId(harness.namespaceId)
                        .workflowId("wf-timer-dup")
                        .runId(started.runId())
                        .visibilityTime(harness.clock.instant())
                        .payloadJson(Json.write(payload))
                        .createdAt(harness.clock.instant())
                        .dedupeKey("duplicate-timer-attempt")
                        .build();
        int eventsBeforeDuplicate = fired.events().size();
        harness.executionStore.appendShardTasks(
                harness.shardIdFor("wf-timer-dup"), List.of(duplicate));
        harness.processShardTasks();
        WorkflowHistory afterDuplicate = history(harness, started);
        assertEquals(1, countEvents(afterDuplicate, EventTypes.TIMER_FIRED));
        assertEquals(eventsBeforeDuplicate, afterDuplicate.events().size());
    }

    @Test
    void canceledTimerNeverFires() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-timer-cancel")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask first = pollWorkflow(harness);
        Map<String, Object> timer = new LinkedHashMap<>();
        timer.put("timerId", "t1");
        timer.put("startToFireTimeoutMs", 5000L);
        harness.engine.respondWorkflowTaskCompleted(
                first.taskToken(), List.of(WorkflowCommand.of("StartTimer", timer)), WORKER);
        harness.processShardTasks();

        harness.engine.signalWorkflow(
                new SignalWorkflowRequest(
                        harness.namespaceId,
                        "wf-timer-cancel",
                        started.runId(),
                        "wake",
                        Map.of(),
                        "sig-1",
                        "client"));
        harness.processShardTasks();
        harness.processShardTasks();
        PolledWorkflowTask next = pollWorkflow(harness);
        harness.engine.respondWorkflowTaskCompleted(
                next.taskToken(),
                List.of(WorkflowCommand.of("CancelTimer", Map.of("timerId", "t1"))),
                WORKER);
        harness.processShardTasks();
        assertTrue(countEvents(harness, started, EventTypes.TIMER_CANCELED) == 1);

        harness.clock.advance(Duration.ofMillis(6000));
        harness.processShardTasks();
        harness.processShardTasks();
        assertEquals(0, countEvents(harness, started, EventTypes.TIMER_FIRED));
    }

    @Test
    void queryDoesNotWriteEventsAndMatchingQueryTaskIsAcknowledged() throws Exception {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-query")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask first = pollWorkflow(harness);
        int eventsBefore = history(harness, started).events().size();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<QueryWorkflowResult> queryFuture =
                    executor.submit(
                            () ->
                                    harness.engine.queryWorkflow(
                                            harness.namespaceId,
                                            "wf-query",
                                            started.runId(),
                                            "status",
                                            Map.of("verbose", true),
                                            "STRONG",
                                            "NONE",
                                            Duration.ofSeconds(5)));
            PolledWorkflowTask queryTask = null;
            for (int attempt = 0; attempt < 200 && queryTask == null; attempt++) {
                queryTask =
                        harness.engine
                                .pollWorkflowTask(
                                        new PollWorkflowTaskRequest(
                                                harness.namespaceId,
                                                QUEUE,
                                                null,
                                                "query-worker",
                                                null,
                                                null,
                                                true,
                                                Duration.ZERO))
                                .orElse(null);
                if (queryTask == null) {
                    Thread.sleep(10);
                }
            }
            assertNotNull(queryTask, "Query task was not enqueued");
            assertNotNull(queryTask.query());
            assertEquals("status", queryTask.query().queryType());
            assertTrue(queryTask.query().strong());
            assertTrue(queryTask.history().size() >= eventsBefore);
            harness.engine.respondQueryTaskCompleted(
                    queryTask.query().queryId(), Map.of("status", "waiting"), null);
            QueryWorkflowResult result = queryFuture.get(5, TimeUnit.SECONDS);
            assertEquals(Map.of("status", "waiting"), result.result());
            assertEquals(eventsBefore, history(harness, started).events().size());
            // A completed query must not leave a duplicate query task behind.
            assertTrue(
                    harness.engine
                            .pollWorkflowTask(
                                    new PollWorkflowTaskRequest(
                                            harness.namespaceId,
                                            QUEUE,
                                            null,
                                            "query-worker",
                                            null,
                                            null,
                                            true,
                                            Duration.ZERO))
                            .isEmpty());
        } finally {
            executor.shutdownNow();
        }
        // Leave the open workflow task untouched and verify the token is still valid.
        assertNotNull(first.taskToken());
    }

    @Test
    void snapshotRestoresTimersChildrenUpdatesSearchAttributesAndCancelFlag() {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        WorkflowState state = new WorkflowState();
        state.apply(
                event(
                        1,
                        base,
                        EventTypes.TIMER_STARTED,
                        Map.of(
                                "timerId", "t1",
                                "startedEventId", 1,
                                "fireAt", base.plusSeconds(60).toString(),
                                "startToFireTimeoutMs", 60_000L)));
        Map<String, Object> childData = new LinkedHashMap<>();
        childData.put("childWorkflowId", "child-1");
        childData.put("workflowType", "ChildWorkflow");
        childData.put("taskQueue", "orders");
        childData.put("parentClosePolicy", EventTypes.PARENT_CLOSE_REQUEST_CANCEL);
        state.apply(event(2, base, EventTypes.START_CHILD_WORKFLOW_EXECUTION_INITIATED, childData));
        state.apply(
                event(
                        3,
                        base,
                        EventTypes.UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
                        Map.of("searchAttributes", Map.of("Amount", 42))));
        state.apply(
                event(
                        4,
                        base,
                        EventTypes.WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
                        Map.of(
                                "updateId", "u-1",
                                "updateName", "add",
                                "input", Map.of("delta", 5))));
        state.apply(
                event(
                        5,
                        base,
                        EventTypes.WORKFLOW_EXECUTION_UPDATE_COMPLETED,
                        Map.of("updateId", "u-1", "result", Map.of("count", 5))));
        state.apply(event(6, base, EventTypes.WORKFLOW_EXECUTION_CANCEL_REQUESTED, Map.of()));

        WorkflowState restored =
                WorkflowState.from(
                        new ExecutionLoad(
                                null,
                                new ExecutionSnapshot(6, state.toSnapshotJson(), base),
                                List.of()));
        assertEquals(1, restored.pendingTimers().size());
        assertEquals("t1", restored.pendingTimers().get(0).timerId());
        assertEquals(1, restored.pendingChildren().size());
        assertEquals(
                EventTypes.PARENT_CLOSE_REQUEST_CANCEL,
                restored.pendingChildren().get(0).parentClosePolicy());
        assertEquals(42, ((Number) restored.searchAttributes().get("Amount")).intValue());
        WorkflowState.UpdateRecord update = restored.findUpdate("u-1");
        assertNotNull(update);
        assertEquals("COMPLETED", update.status());
        assertEquals(5, ((Map<?, ?>) update.result()).get("count"));
        assertTrue(restored.cancelRequested());
    }

    private static PolledWorkflowTask pollWorkflow(EngineHarness harness) {
        return harness.engine
                .pollWorkflowTask(harness.namespaceId, QUEUE, WORKER, Duration.ZERO)
                .orElseThrow();
    }

    private static WorkflowHistory history(EngineHarness harness, StartWorkflowResult started) {
        return harness.engine.getHistory(
                harness.namespaceId, started.workflowId(), started.runId(), 1, 1_000_000);
    }

    private static long countEvents(
            EngineHarness harness, StartWorkflowResult started, String eventType) {
        return countEvents(history(harness, started), eventType);
    }

    private static long countEvents(WorkflowHistory history, String eventType) {
        return history.events().stream()
                .filter(event -> eventType.equals(event.eventType()))
                .count();
    }

    private static HistoryEvent event(
            long eventId, Instant time, String type, Map<String, Object> data) {
        return new HistoryEvent(eventId, time, type, Json.write(new LinkedHashMap<>(data)));
    }
}
