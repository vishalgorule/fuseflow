package io.fuseflow.sdk.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.workflow.WorkflowContext;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class WorkflowReplayerTest {

    @WorkflowInterface
    interface OrderWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    static class OrderWorkflowImpl implements OrderWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            Object activityResult =
                    WorkflowContext.current().executeActivity("PaymentActivity", request);
            Object charged = ((Map<?, ?>) activityResult).get("charged");
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("status", "ok");
            result.put("charged", charged);
            return result;
        }
    }

    private final WorkflowReplayer replayer = new WorkflowReplayer();

    @Test
    void replaysFirstWorkflowTaskAndSchedulesActivity() {
        ReplayResult result =
                replayer.replay(OrderWorkflowImpl.class, firstTaskHistory());

        assertEquals(1, result.commands().size());
        ReplayCommand command = result.commands().get(0);
        assertEquals("ScheduleActivityTask", command.commandType());
        assertEquals("act-1", command.attributes().get("activityId"));
        assertEquals("PaymentActivity", command.attributes().get("activityType"));
        assertEquals(
                Map.of("orderId", "o-1", "amount", 100), command.attributes().get("input"));
        assertTrue(result.recordedCommands().isEmpty());
    }

    @Test
    void replaysActivityResultAndProducesCompletionCommand() {
        ReplayResult result =
                replayer.replay(OrderWorkflowImpl.class, afterActivityHistory(false));

        assertEquals(1, result.commands().size());
        ReplayCommand command = result.commands().get(0);
        assertEquals("CompleteWorkflowExecution", command.commandType());
        assertEquals(
                Map.of("status", "ok", "charged", true), command.attributes().get("result"));
        assertEquals(1, result.recordedCommands().size());
        assertEquals("ScheduleActivityTask", result.recordedCommands().get(0).commandType());
    }

    @Test
    void completedHistoryValidatesRecordedCommandsAndProducesNoNewCommands() {
        ReplayResult result =
                replayer.replay(OrderWorkflowImpl.class, afterActivityHistory(true));

        assertTrue(result.commands().isEmpty());
        assertEquals(2, result.recordedCommands().size());
        assertEquals(
                "CompleteWorkflowExecution", result.recordedCommands().get(1).commandType());
    }

    @Test
    void rejectsChangedActivityTypeAsNonDeterminism() {
        ReplayEvent scheduled =
                new ReplayEvent(
                        5,
                        "ActivityTaskScheduled",
                        Map.of(
                                "activityId", "act-1",
                                "activityType", "OtherActivity",
                                "taskQueue", "orders",
                                "input", Map.of("orderId", "o-1", "amount", 100)));
        List<ReplayEvent> history = new java.util.ArrayList<>(afterActivityHistory(false));
        history.set(4, scheduled);

        assertThrows(
                NonDeterminismException.class,
                () -> replayer.replay(OrderWorkflowImpl.class, history));
    }

    @Test
    void activityFailureBecomesWorkflowFailureWhenUnhandled() {
        List<ReplayEvent> history = new java.util.ArrayList<>(afterActivityHistory(false));
        history.set(
                6,
                new ReplayEvent(
                        7,
                        "ActivityTaskFailed",
                        Map.of(
                                "scheduledEventId",
                                5,
                                "failure",
                                Map.of("type", "Boom", "message", "payment failed"))));

        ReplayResult result = replayer.replay(OrderWorkflowImpl.class, history);

        assertEquals(1, result.commands().size());
        assertEquals("FailWorkflowExecution", result.commands().get(0).commandType());
        assertEquals(1, result.recordedCommands().size());
    }

    private static List<ReplayEvent> firstTaskHistory() {
        return List.of(
                new ReplayEvent(
                        1,
                        "WorkflowExecutionStarted",
                        Map.of(
                                "workflowId", "order-1",
                                "runId", "run-1",
                                "workflowType", "UnregisteredWorkflowType",
                                "input", Map.of("orderId", "o-1", "amount", 100))),
                new ReplayEvent(2, "WorkflowTaskScheduled", Map.of()),
                new ReplayEvent(3, "WorkflowTaskStarted", Map.of()));
    }

    private static List<ReplayEvent> afterActivityHistory(boolean completed) {
        List<ReplayEvent> history = new java.util.ArrayList<>();
        history.add(
                new ReplayEvent(
                        1,
                        "WorkflowExecutionStarted",
                        Map.of(
                                "workflowId", "order-1",
                                "runId", "run-1",
                                "workflowType", "UnregisteredWorkflowType",
                                "input", Map.of("orderId", "o-1", "amount", 100))));
        history.add(new ReplayEvent(2, "WorkflowTaskScheduled", Map.of()));
        history.add(new ReplayEvent(3, "WorkflowTaskStarted", Map.of()));
        history.add(new ReplayEvent(4, "WorkflowTaskCompleted", Map.of()));
        history.add(
                new ReplayEvent(
                        5,
                        "ActivityTaskScheduled",
                        Map.of(
                                "activityId", "act-1",
                                "activityType", "PaymentActivity",
                                "taskQueue", "orders",
                                "input", Map.of("orderId", "o-1", "amount", 100))));
        history.add(
                new ReplayEvent(6, "ActivityTaskStarted", Map.of("scheduledEventId", 5)));
        history.add(
                new ReplayEvent(
                        7,
                        "ActivityTaskCompleted",
                        Map.of("scheduledEventId", 5, "result", Map.of("charged", true))));
        history.add(new ReplayEvent(8, "WorkflowTaskScheduled", Map.of()));
        history.add(new ReplayEvent(9, "WorkflowTaskStarted", Map.of()));
        if (completed) {
            history.add(new ReplayEvent(10, "WorkflowTaskCompleted", Map.of()));
            history.add(
                    new ReplayEvent(
                            11,
                            "WorkflowExecutionCompleted",
                            Map.of(
                                    "result",
                                    Map.of("status", "ok", "charged", true))));
        }
        return history;
    }
}
