package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.contracts.model.HistoryEvent;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class HistoryM3Test {

    private static final String QUEUE = "orders";
    private static final String WORKER = "worker-1";
    private static final String STICKY_QUEUE = QUEUE + ":" + WORKER;

    @Test
    void activityRetriesServerSideWithoutWakingWorkflow() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-retry")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask firstTask = pollWorkflow(harness);
        harness.engine.respondWorkflowTaskCompleted(
                firstTask.taskToken(), List.of(scheduleActivity("act-1", Map.of())), WORKER);
        harness.processShardTasks();

        // The schedule event carries a server-generated idempotency key.
        WorkflowHistory afterSchedule = history(harness, started);
        HistoryEvent scheduledEvent = afterSchedule.events().get(afterSchedule.events().size() - 1);
        assertEquals(EventTypes.ACTIVITY_TASK_SCHEDULED, scheduledEvent.eventType());
        Map<String, Object> scheduledData = Json.readMap(scheduledEvent.dataJson());
        assertNotNull(scheduledData.get(HistoryFields.IDEMPOTENCY_KEY));

        PolledActivityTask attempt1 = pollActivity(harness);
        assertEquals(1, attempt1.attempt());
        harness.engine.respondActivityTaskFailed(
                attempt1.taskToken(), Map.of("type", "Boom", "message", "first try"), WORKER);

        // No workflow task is scheduled for the intermediate retry failure.
        WorkflowHistory afterFailure = history(harness, started);
        assertEquals(7, afterFailure.events().size());
        assertEquals(
                EventTypes.ACTIVITY_TASK_FAILED,
                afterFailure.events().get(afterFailure.events().size() - 1).eventType());
        assertEquals(
                EventTypes.RETRY_STATE_RETRY,
                Json.string(
                        Json.readMap(afterFailure.events().get(afterFailure.events().size() - 1).dataJson()),
                        HistoryFields.RETRY_STATE));
        assertTrue(
                harness.engine
                        .pollWorkflowTask(harness.namespaceId, QUEUE, WORKER, Duration.ZERO)
                        .isEmpty());
        assertEquals(
                io.fuseflow.contracts.model.WorkflowStatus.RUNNING,
                harness.engine
                        .describeWorkflow(harness.namespaceId, "wf-retry", started.runId())
                        .status());

        // The retry backoff timer fires, dispatches attempt 2, and the workflow wakes only after
        // attempt 2 completes.
        harness.clock.advance(Duration.ofSeconds(1));
        harness.processShardTasks();
        harness.processShardTasks();
        PolledActivityTask attempt2 = pollActivity(harness);
        assertEquals(2, attempt2.activityId().equals("act-1") ? 2 : -1);
        assertEquals(2, attempt2.attempt());
        harness.engine.respondActivityTaskCompleted(attempt2.taskToken(), Map.of("ok", true));
        harness.processShardTasks();
        Optional<PolledWorkflowTask> next = pollWorkflowOptional(harness);
        assertTrue(next.isPresent(), "Final activity result must schedule a workflow task");
        assertEquals(1, next.get().attempt());
        assertFalse(next.get().sticky());
    }

    @Test
    void stickyDeltaTaskAndStickyStateMissingFallbackToFullReplay() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-sticky")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask firstTask = pollWorkflow(harness);
        long firstStartedEventId = firstTask.startedEventId();
        assertFalse(firstTask.sticky());
        assertEquals(0, firstTask.previousStartedEventId());
        harness.engine.respondWorkflowTaskCompleted(
                firstTask.taskToken(),
                List.of(scheduleActivity("act-1", Map.of())),
                WORKER,
                new StickyAttributes(STICKY_QUEUE, 5_000));
        harness.processShardTasks();
        PolledActivityTask activity = pollActivity(harness);
        harness.engine.respondActivityTaskCompleted(
                activity.taskToken(), Map.of("charged", true));
        harness.processShardTasks();
        harness.processShardTasks();

        PolledWorkflowTask stickyTask =
                harness.engine
                        .pollWorkflowTask(
                                new PollWorkflowTaskRequest(
                                        harness.namespaceId,
                                        QUEUE,
                                        null,
                                        WORKER,
                                        null,
                                        new StickyAttributes(STICKY_QUEUE, 5_000),
                                        false,
                                        Duration.ZERO))
                        .orElseThrow();
        assertTrue(stickyTask.sticky());
        assertEquals(firstStartedEventId, stickyTask.previousStartedEventId());
        assertEquals(firstStartedEventId + 1, stickyTask.history().get(0).eventId());
        assertEquals(9, stickyTask.historyLength());
        assertEquals(6, stickyTask.history().size());

        // Simulate a worker that lost its cached state.
        harness.engine.respondWorkflowTaskFailed(
                stickyTask.taskToken(),
                "STICKY_STATE_MISSING",
                Map.of("message", "no cached state"),
                WORKER);
        harness.processShardTasks();

        PolledWorkflowTask fullTask = pollWorkflow(harness);
        assertFalse(fullTask.sticky());
        assertEquals(0, fullTask.previousStartedEventId());
        assertEquals(1, fullTask.history().get(0).eventId());
        assertEquals(12, fullTask.historyLength());
        assertTrue(
                fullTask.history().stream()
                        .anyMatch(
                                event ->
                                        EventTypes.WORKFLOW_TASK_FAILED.equals(event.eventType())
                                                && "STICKY_STATE_MISSING"
                                                        .equals(
                                                                Json.string(
                                                                        Json.readMap(event.dataJson()),
                                                                        HistoryFields.CAUSE))));
        assertEquals(2, fullTask.attempt());
        WorkflowHistory history = history(harness, started);
        assertEquals(EventTypes.WORKFLOW_TASK_STARTED, history.events().get(history.events().size() - 1).eventType());
    }

    @Test
    void stickyScheduleToStartTimeoutFallsBackToNormalQueueWithoutFailure() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-sticky-timeout")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask firstTask = pollWorkflow(harness);
        harness.engine.respondWorkflowTaskCompleted(
                firstTask.taskToken(),
                List.of(scheduleActivity("act-1", Map.of())),
                WORKER,
                new StickyAttributes(STICKY_QUEUE, 5_000));
        harness.processShardTasks();
        PolledActivityTask activity = pollActivity(harness);
        harness.engine.respondActivityTaskCompleted(activity.taskToken(), Map.of("ok", true));
        harness.processShardTasks();
        harness.processShardTasks();

        // Do not poll the sticky queue. Advance past the 5 second sticky timer.
        harness.clock.advance(Duration.ofSeconds(5));
        harness.processShardTasks();
        harness.processShardTasks();
        PolledWorkflowTask normalTask = pollWorkflow(harness);
        assertFalse(normalTask.sticky());
        assertEquals(0, normalTask.previousStartedEventId());
        assertEquals(1, normalTask.history().get(0).eventId());
        WorkflowHistory history = history(harness, started);
        HistoryEvent timedOut = history.events().get(history.events().size() - 3);
        assertEquals(EventTypes.WORKFLOW_TASK_TIMED_OUT, timedOut.eventType());
        assertEquals(
                EventTypes.TIMEOUT_SCHEDULE_TO_START,
                Json.string(Json.readMap(timedOut.dataJson()), HistoryFields.TIMEOUT_TYPE));
        assertTrue(
                history.events().stream()
                        .noneMatch(event -> EventTypes.WORKFLOW_TASK_FAILED.equals(event.eventType())));
    }

    @Test
    void workflowTaskStartToCloseTimeoutRetriesOnNormalQueueWithBackoff() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-wf-timeout")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .workflowTaskTimeoutMs(1_000)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask first = pollWorkflow(harness);
        harness.clock.advance(Duration.ofSeconds(1));
        harness.processShardTasks();
        harness.processShardTasks();

        // The timed-out token is stale.
        assertThrows(
                HistoryException.class,
                () ->
                        harness.engine.respondWorkflowTaskCompleted(
                                first.taskToken(),
                                List.of(completeWorkflow()),
                                WORKER));

        // The retry has a 1 second backoff before its transfer becomes ready.
        harness.clock.advance(Duration.ofSeconds(1));
        harness.processShardTasks();
        PolledWorkflowTask retry = pollWorkflow(harness);
        assertFalse(retry.sticky());
        assertEquals(0, retry.previousStartedEventId());
        assertEquals(2, retry.attempt());
        WorkflowHistory history = history(harness, started);
        assertTrue(
                history.events().stream()
                        .anyMatch(event -> EventTypes.WORKFLOW_TASK_TIMED_OUT.equals(event.eventType())));
        assertEquals(EventTypes.WORKFLOW_TASK_STARTED, history.events().get(history.events().size() - 1).eventType());
    }

    @Test
    void activityTimeoutRetriesThenByIdCompletionAcceptsOneResult() {
        EngineHarness harness = new EngineHarness();
        StartWorkflowResult started =
                harness.start(
                        StartWorkflowRequest.builder()
                                .namespaceId(harness.namespaceId)
                                .workflowId("wf-act-timeout")
                                .workflowType("TestWorkflow")
                                .taskQueue(QUEUE)
                                .build());
        harness.processShardTasks();
        PolledWorkflowTask first = pollWorkflow(harness);
        Map<String, Object> retryPolicy = new LinkedHashMap<>();
        retryPolicy.put("maxAttempts", 2);
        retryPolicy.put("initialIntervalMs", 100);
        retryPolicy.put("backoffCoefficient", 1.0);
        retryPolicy.put("maxIntervalMs", 100);
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("startToCloseTimeoutMs", 500);
        options.put("retryPolicy", retryPolicy);
        harness.engine.respondWorkflowTaskCompleted(
                first.taskToken(), List.of(scheduleActivity("act-1", options)), WORKER);
        harness.processShardTasks();

        PolledActivityTask attempt1 = pollActivity(harness);
        harness.engine.recordActivityTaskHeartbeat(attempt1.taskToken(), Map.of("percent", 10));
        harness.clock.advance(Duration.ofMillis(500));
        harness.processShardTasks();
        harness.processShardTasks();
        harness.clock.advance(Duration.ofMillis(100));
        harness.processShardTasks();
        harness.processShardTasks();

        PolledActivityTask attempt2 = pollActivity(harness);
        assertEquals(2, attempt2.attempt());
        assertEquals(Map.of("percent", 10), attempt2.heartbeatDetails());
        assertNotNull(attempt1.idempotencyKey());
        assertEquals(attempt1.idempotencyKey(), attempt2.idempotencyKey());
        harness.engine.respondActivityTaskCompletedById(
                harness.namespaceId,
                "wf-act-timeout",
                started.runId(),
                "act-1",
                Map.of("done", true));

        // Duplicate completion from the old token is rejected and does not add a second result.
        assertThrows(
                HistoryException.class,
                () ->
                        harness.engine.respondActivityTaskCompleted(
                                attempt1.taskToken(), Map.of("late", true)));
        WorkflowHistory history = history(harness, started);
        long completedEvents =
                history.events().stream()
                        .filter(event -> EventTypes.ACTIVITY_TASK_COMPLETED.equals(event.eventType()))
                        .count();
        assertEquals(1, completedEvents);
        long timedOutEvents =
                history.events().stream()
                        .filter(event -> EventTypes.ACTIVITY_TASK_TIMED_OUT.equals(event.eventType()))
                        .count();
        assertEquals(1, timedOutEvents);
        HistoryEvent timedOut =
                history.events().stream()
                        .filter(event -> EventTypes.ACTIVITY_TASK_TIMED_OUT.equals(event.eventType()))
                        .findFirst()
                        .orElseThrow();
        Map<String, Object> timedOutData = Json.readMap(timedOut.dataJson());
        assertEquals(
                EventTypes.TIMEOUT_START_TO_CLOSE,
                Json.string(timedOutData, HistoryFields.TIMEOUT_TYPE));
        assertEquals(
                EventTypes.RETRY_STATE_RETRY,
                Json.string(timedOutData, HistoryFields.RETRY_STATE));

        harness.processShardTasks();
        PolledWorkflowTask next = pollWorkflow(harness);
        harness.engine.respondWorkflowTaskCompleted(
                next.taskToken(), List.of(completeWorkflow()), WORKER);
        assertEquals(
                io.fuseflow.contracts.model.WorkflowStatus.COMPLETED,
                harness.engine
                        .describeWorkflow(harness.namespaceId, "wf-act-timeout", started.runId())
                        .status());
    }

    @Test
    void chunkedWorkflowTaskHistoryUsesOpenTaskTokenAndRejectsStaleToken() {
        EngineHarness harness = new EngineHarness();
        harness.start(
                StartWorkflowRequest.builder()
                        .namespaceId(harness.namespaceId)
                        .workflowId("wf-history-pages")
                        .workflowType("TestWorkflow")
                        .taskQueue(QUEUE)
                        .build());
        harness.processShardTasks();
        PolledWorkflowTask task = pollWorkflow(harness);
        WorkflowHistory page =
                harness.engine.getWorkflowTaskHistory(task.taskToken(), "2");
        assertEquals(2, page.events().get(0).eventId());
        assertEquals(3, page.events().get(page.events().size() - 1).eventId());
        assertTrue(page.nextPageToken() == null || page.nextPageToken().isEmpty());
        assertThrows(
                HistoryException.class,
                () -> harness.engine.getWorkflowTaskHistory(task.taskToken(), "bad-token"));
        harness.engine.respondWorkflowTaskCompleted(
                task.taskToken(), List.of(completeWorkflow()), WORKER);
        assertThrows(
                HistoryException.class,
                () -> harness.engine.getWorkflowTaskHistory(task.taskToken(), null));
    }

    @Test
    void chunkedWorkflowTaskHistoryReturnsRemainingEvents() {
        EngineHarness harness = new EngineHarness();
        harness.start(
                StartWorkflowRequest.builder()
                        .namespaceId(harness.namespaceId)
                        .workflowId("wf-history-chunks")
                        .workflowType("TestWorkflow")
                        .taskQueue(QUEUE)
                        .build());
        harness.processShardTasks();
        PolledWorkflowTask first = pollWorkflow(harness);
        List<WorkflowCommand> commands = new ArrayList<>();
        for (int i = 1; i <= 1000; i++) {
            commands.add(scheduleActivity("act-" + i, Map.of()));
        }
        harness.engine.respondWorkflowTaskCompleted(first.taskToken(), commands, WORKER);
        for (int i = 0; i < 150; i++) {
            harness.processShardTasks();
        }
        PolledActivityTask activity = pollActivity(harness);
        harness.engine.respondActivityTaskCompleted(
                activity.taskToken(), Map.of("done", true));
        for (int i = 0; i < 5; i++) {
            harness.processShardTasks();
        }

        PolledWorkflowTask task = pollWorkflow(harness);
        assertEquals(1008, task.historyLength());
        assertEquals(1000, task.history().size());
        assertEquals(1, task.history().get(0).eventId());
        assertEquals(1000, task.history().get(999).eventId());
        assertEquals("1001", task.nextPageToken());

        WorkflowHistory rest =
                harness.engine.getWorkflowTaskHistory(task.taskToken(), task.nextPageToken());
        assertEquals(8, rest.events().size());
        assertEquals(1001, rest.events().get(0).eventId());
        assertEquals(1008, rest.events().get(7).eventId());
        assertTrue(rest.nextPageToken() == null || rest.nextPageToken().isBlank());
    }

    private static PolledWorkflowTask pollWorkflow(EngineHarness harness) {
        return pollWorkflowOptional(harness).orElseThrow();
    }

    private static Optional<PolledWorkflowTask> pollWorkflowOptional(EngineHarness harness) {
        return harness.engine.pollWorkflowTask(
                harness.namespaceId, QUEUE, WORKER, Duration.ZERO);
    }

    private static PolledActivityTask pollActivity(EngineHarness harness) {
        return harness.engine
                .pollActivityTask(harness.namespaceId, QUEUE, WORKER, Duration.ZERO)
                .orElseThrow();
    }

    private static WorkflowHistory history(EngineHarness harness, StartWorkflowResult started) {
        return harness.engine.getHistory(
                harness.namespaceId, started.workflowId(), started.runId(), 1, 1_000_000);
    }

    private static WorkflowCommand scheduleActivity(
            String activityId, Map<String, Object> options) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("activityId", activityId);
        attributes.put("activityType", "PaymentActivity");
        attributes.put("input", Map.of("orderId", "order-1"));
        attributes.putAll(options);
        return WorkflowCommand.of("ScheduleActivityTask", attributes);
    }

    private static WorkflowCommand completeWorkflow() {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("result", Map.of("ok", true));
        return WorkflowCommand.of("CompleteWorkflowExecution", attributes);
    }
}
