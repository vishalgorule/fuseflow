package io.fuseflow.sdk.worker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.replay.NonDeterminismException;
import io.fuseflow.sdk.replay.ReplayCommand;
import io.fuseflow.sdk.replay.ReplayEvent;
import io.fuseflow.sdk.workflow.Promise;
import io.fuseflow.sdk.workflow.WorkflowContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

class LiveWorkflowTest {

    @WorkflowInterface
    public interface OrderWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    @ActivityInterface
    public interface PaymentActivity {
        Map<String, Object> charge(Map<String, Object> request);
    }

    public static final class OrderWorkflowImpl implements OrderWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            Object charged =
                    WorkflowContext.current().executeActivity("PaymentActivity", request);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("status", "ok");
            result.put("charged", ((Map<?, ?>) charged).get("charged"));
            return result;
        }
    }

    @WorkflowInterface
    public interface ParallelWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class ParallelWorkflowImpl implements ParallelWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext context = WorkflowContext.current();
            Promise<Object> first = context.scheduleActivity("PaymentActivity", Map.of("id", 1));
            Promise<Object> second = context.scheduleActivity("PaymentActivity", Map.of("id", 2));
            Object winner = Promise.anyOf(List.of(first, second)).get();
            List<Object> all = Promise.allOf(List.of(first, second)).get();
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("winner", winner);
            result.put("count", all.size());
            return result;
        }
    }

    @WorkflowInterface
    public interface WaitWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> input);
    }

    public static final class WaitWorkflowImpl implements WaitWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> input) {
            WorkflowContext context = WorkflowContext.current();
            Map<String, Object> result = new LinkedHashMap<>();
            Object timeout = context.awaitSignal("command", Duration.ofSeconds(1));
            context.executeActivity("PaymentActivity", Map.of("step", 1));
            result.put("first", timeout == null ? "timeout" : "signal");
            Object signal = context.awaitSignal("command", Duration.ofSeconds(1));
            context.executeActivity("OrderActivity", Map.of("step", 2));
            result.put("second", signal == null ? "timeout" : "signal");
            return result;
        }
    }

    @Test
    void fullReplayRespectsTimerAndSignalEventOrder() {
        UUID runId = UUID.randomUUID();
        LiveWorkflow live =
                new LiveWorkflow(
                        runId,
                        "wait-1",
                        "WaitWorkflow",
                        WaitWorkflowImpl.class,
                        List.of(
                                new ReplayEvent(
                                        1,
                                        "WorkflowExecutionStarted",
                                        Map.of("workflowId", "wait-1", "input", Map.of())),
                                new ReplayEvent(2, "WorkflowTaskScheduled", Map.of()),
                                new ReplayEvent(3, "WorkflowTaskStarted", Map.of()),
                                new ReplayEvent(4, "WorkflowTaskCompleted", Map.of()),
                                new ReplayEvent(5, "TimerStarted", Map.of("timerId", "timer-1")),
                                new ReplayEvent(6, "TimerFired", Map.of("timerId", "timer-1")),
                                new ReplayEvent(
                                        7,
                                        "ActivityTaskScheduled",
                                        Map.of(
                                                "activityId", "act-1",
                                                "activityType", "PaymentActivity",
                                                "input", Map.of("step", 1))),
                                new ReplayEvent(
                                        8,
                                        "ActivityTaskCompleted",
                                        Map.of("scheduledEventId", 7, "result", Map.of())),
                                new ReplayEvent(9, "TimerStarted", Map.of("timerId", "timer-2")),
                                new ReplayEvent(
                                        10,
                                        "WorkflowExecutionSignaled",
                                        Map.of(
                                                "signalName", "command",
                                                "input", Map.of("type", "trigger"))),
                                new ReplayEvent(11, "TimerCanceled", Map.of("timerId", "timer-2")),
                                new ReplayEvent(
                                        12,
                                        "ActivityTaskScheduled",
                                        Map.of(
                                                "activityId", "act-2",
                                                "activityType", "OrderActivity",
                                                "input", Map.of("step", 2))),
                                new ReplayEvent(
                                        13,
                                        "ActivityTaskCompleted",
                                        Map.of("scheduledEventId", 12, "result", Map.of())),
                                new ReplayEvent(14, "WorkflowTaskScheduled", Map.of()),
                                new ReplayEvent(15, "WorkflowTaskStarted", Map.of())));
        List<ReplayCommand> commands = live.startTask();
        assertEquals(1, commands.size());
        assertEquals("CompleteWorkflowExecution", commands.get(0).commandType());
        @SuppressWarnings("unchecked")
        Map<String, Object> result =
                (Map<String, Object>) commands.get(0).attributes().get("result");
        assertEquals("timeout", result.get("first"));
        assertEquals("signal", result.get("second"));
    }

    @Test
    void parallelActivityPromisesResolveAnyOfAndAllOf() {
        UUID runId = UUID.randomUUID();
        LiveWorkflow live =
                new LiveWorkflow(
                        runId,
                        "parallel-1",
                        "ParallelWorkflow",
                        ParallelWorkflowImpl.class,
                        List.of(
                                new ReplayEvent(
                                        1,
                                        "WorkflowExecutionStarted",
                                        Map.of("workflowId", "parallel-1", "input", Map.of())),
                                new ReplayEvent(2, "WorkflowTaskScheduled", Map.of()),
                                new ReplayEvent(3, "WorkflowTaskStarted", Map.of())));
        List<ReplayCommand> scheduled = live.startTask();
        assertEquals(2, scheduled.size());
        assertEquals("act-1", scheduled.get(0).attributes().get("activityId"));
        assertEquals("act-2", scheduled.get(1).attributes().get("activityId"));

        List<ReplayEvent> secondDone =
                List.of(
                        new ReplayEvent(4, "WorkflowTaskCompleted", Map.of()),
                        new ReplayEvent(
                                5,
                                "ActivityTaskScheduled",
                                Map.of(
                                        "activityId", "act-1",
                                        "activityType", "PaymentActivity",
                                        "input", Map.of("id", 1))),
                        new ReplayEvent(
                                6,
                                "ActivityTaskScheduled",
                                Map.of(
                                        "activityId", "act-2",
                                        "activityType", "PaymentActivity",
                                        "input", Map.of("id", 2))),
                        new ReplayEvent(
                                7,
                                "ActivityTaskCompleted",
                                Map.of(
                                        "scheduledEventId", 6,
                                        "result", Map.of("charged", false))),
                        new ReplayEvent(8, "WorkflowTaskScheduled", Map.of()),
                        new ReplayEvent(9, "WorkflowTaskStarted", Map.of()));
        List<ReplayCommand> waiting = live.resumeWithDelta(secondDone);
        assertTrue(waiting.isEmpty());
        assertFalse(live.isTerminal());

        List<ReplayEvent> firstDone =
                List.of(
                        new ReplayEvent(
                                10,
                                "ActivityTaskCompleted",
                                Map.of(
                                        "scheduledEventId", 5,
                                        "result", Map.of("charged", true))),
                        new ReplayEvent(11, "WorkflowTaskScheduled", Map.of()),
                        new ReplayEvent(12, "WorkflowTaskStarted", Map.of()));
        List<ReplayCommand> completed = live.resumeWithDelta(firstDone);
        assertEquals(1, completed.size());
        assertEquals("CompleteWorkflowExecution", completed.get(0).commandType());
        @SuppressWarnings("unchecked")
        Map<String, Object> result =
                (Map<String, Object>) completed.get(0).attributes().get("result");
        assertEquals(Map.of("charged", false), result.get("winner"));
        assertEquals(2, result.get("count"));
    }

    @Test
    void stickyDeltaResumesParkedWorkflowWithoutReplay() {
        UUID runId = UUID.randomUUID();
        LiveWorkflow live =
                new LiveWorkflow(
                        runId,
                        "order-1",
                        "OrderWorkflow",
                        OrderWorkflowImpl.class,
                        firstTaskHistory(runId));
        List<ReplayCommand> firstCommands = live.startTask();
        assertEquals(1, firstCommands.size());
        assertEquals("ScheduleActivityTask", firstCommands.get(0).commandType());
        assertEquals("act-1", firstCommands.get(0).attributes().get("activityId"));
        assertEquals("PaymentActivity", firstCommands.get(0).attributes().get("activityType"));
        assertFalse(live.isTerminal());

        List<ReplayCommand> completionCommands = live.resumeWithDelta(afterRetryHistory());
        assertEquals(1, completionCommands.size());
        assertEquals("CompleteWorkflowExecution", completionCommands.get(0).commandType());
        @SuppressWarnings("unchecked")
        Map<String, Object> result =
                (Map<String, Object>) completionCommands.get(0).attributes().get("result");
        assertEquals("ok", result.get("status"));
        assertEquals(true, result.get("charged"));
        assertTrue(live.isTerminal());
    }

    @Test
    void fullReplayUsesRecordedActivityAndCompletes() {
        UUID runId = UUID.randomUUID();
        List<ReplayEvent> fullHistory = new ArrayList<>(firstTaskHistory(runId));
        fullHistory.addAll(afterRetryHistory());
        LiveWorkflow live =
                new LiveWorkflow(
                        runId,
                        "order-1",
                        "OrderWorkflow",
                        OrderWorkflowImpl.class,
                        fullHistory);
        List<ReplayCommand> commands = live.startTask();
        assertEquals(1, commands.size());
        assertEquals("CompleteWorkflowExecution", commands.get(0).commandType());
        assertTrue(live.isTerminal());
    }

    @Test
    void recordedActivityMismatchRaisesNonDeterminism() {
        UUID runId = UUID.randomUUID();
        List<ReplayEvent> history = new ArrayList<>(firstTaskHistory(runId));
        history.add(new ReplayEvent(4, "WorkflowTaskCompleted", Map.of()));
        history.add(
                new ReplayEvent(
                        5,
                        "ActivityTaskScheduled",
                        Map.of(
                                "activityId", "act-1",
                                "activityType", "OtherActivity",
                                "input", Map.of("orderId", "o-1"))));
        LiveWorkflow live =
                new LiveWorkflow(
                        runId,
                        "order-1",
                        "OrderWorkflow",
                        OrderWorkflowImpl.class,
                        history);
        Assertions.assertThrows(NonDeterminismException.class, live::startTask);
    }

    @Test
    void activityFailureBecomesWorkflowFailure() {
        UUID runId = UUID.randomUUID();
        List<ReplayEvent> history = new ArrayList<>(firstTaskHistory(runId));
        history.add(new ReplayEvent(4, "WorkflowTaskCompleted", Map.of()));
        history.add(
                new ReplayEvent(
                        5,
                        "ActivityTaskScheduled",
                        Map.of(
                                "activityId", "act-1",
                                "activityType", "PaymentActivity",
                                "input", Map.of("orderId", "o-1"))));
        history.add(
                new ReplayEvent(
                        6,
                        "ActivityTaskFailed",
                        Map.of(
                                "scheduledEventId", 5,
                                "retryState", "RETRY",
                                "failure", Map.of("message", "first try"))));
        history.add(
                new ReplayEvent(
                        7,
                        "ActivityTaskStarted",
                        Map.of("scheduledEventId", 5, "attempt", 2)));
        history.add(
                new ReplayEvent(
                        8,
                        "ActivityTaskFailed",
                        Map.of(
                                "scheduledEventId", 5,
                                "retryState", "RETRY_EXHAUSTED",
                                "failure", Map.of("message", "final"))));
        LiveWorkflow live =
                new LiveWorkflow(
                        runId,
                        "order-1",
                        "OrderWorkflow",
                        OrderWorkflowImpl.class,
                        history);
        List<ReplayCommand> commands = live.startTask();
        assertEquals(1, commands.size());
        assertEquals("FailWorkflowExecution", commands.get(0).commandType());
        assertNotNull(commands.get(0).attributes().get("failure"));
    }

    @Test
    void cacheEvictsLeastRecentlyUsedWorkflow() {
        WorkflowStateCache cache = new WorkflowStateCache(1);
        UUID run1 = UUID.randomUUID();
        UUID run2 = UUID.randomUUID();
        LiveWorkflow first =
                new LiveWorkflow(
                        run1, "wf-1", "OrderWorkflow", OrderWorkflowImpl.class,
                        firstTaskHistory(run1));
        LiveWorkflow second =
                new LiveWorkflow(
                        run2, "wf-2", "OrderWorkflow", OrderWorkflowImpl.class,
                        firstTaskHistory(run2));
        first.startTask();
        second.startTask();
        cache.put(run1, first);
        cache.put(run2, second);
        Assertions.assertNull(cache.get(run1));
        assertNotNull(cache.get(run2));
        org.junit.jupiter.api.Assertions.assertTrue(first.isClosed());
        org.junit.jupiter.api.Assertions.assertFalse(second.isClosed());
        cache.closeAll();
    }

    private static List<ReplayEvent> firstTaskHistory(UUID runId) {
        return List.of(
                new ReplayEvent(
                        1,
                        "WorkflowExecutionStarted",
                        Map.of(
                                "workflowId", "order-1",
                                "runId", runId.toString(),
                                "workflowType", "OrderWorkflow",
                                "input", Map.of("orderId", "o-1"))),
                new ReplayEvent(2, "WorkflowTaskScheduled", Map.of()),
                new ReplayEvent(3, "WorkflowTaskStarted", Map.of()));
    }

    private static List<ReplayEvent> afterRetryHistory() {
        return List.of(
                new ReplayEvent(4, "WorkflowTaskCompleted", Map.of()),
                new ReplayEvent(
                        5,
                        "ActivityTaskScheduled",
                        Map.of(
                                "activityId", "act-1",
                                "activityType", "PaymentActivity",
                                "input", Map.of("orderId", "o-1"))),
                new ReplayEvent(
                        6,
                        "ActivityTaskStarted",
                        Map.of("scheduledEventId", 5, "attempt", 1)),
                new ReplayEvent(
                        7,
                        "ActivityTaskFailed",
                        Map.of(
                                "scheduledEventId", 5,
                                "attempt", 1,
                                "retryState", "RETRY",
                                "failure", Map.of("message", "try once"))),
                new ReplayEvent(
                        8,
                        "ActivityTaskStarted",
                        Map.of("scheduledEventId", 5, "attempt", 2)),
                new ReplayEvent(
                        9,
                        "ActivityTaskCompleted",
                        Map.of(
                                "scheduledEventId", 5,
                                "attempt", 2,
                                "result", Map.of("charged", true))),
                new ReplayEvent(10, "WorkflowTaskScheduled", Map.of()),
                new ReplayEvent(11, "WorkflowTaskStarted", Map.of()));
    }
}
