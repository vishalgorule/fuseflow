package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.WorkflowCommand;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

class WorkflowCommandProcessorTest {

    @Test
    void rejectsUnknownTerminalOrderAndTooManyCommands() {
        HistoryException unknown =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        List.of(WorkflowCommand.of("UnknownCommand", Map.of()))));
        assertEquals(Code.INVALID_ARGUMENT, unknown.code());

        HistoryException order =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        List.of(
                                                WorkflowCommand.of(
                                                        WorkflowCommands.COMPLETE_WORKFLOW_EXECUTION,
                                                        Map.of()),
                                                WorkflowCommand.of(
                                                        WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                                        Map.of()))));
        assertEquals(Code.INVALID_ARGUMENT, order.code());

        WorkflowCommand empty = WorkflowCommand.of(WorkflowCommands.SCHEDULE_ACTIVITY_TASK, Map.of());
        HistoryException tooMany =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        Collections.nCopies(
                                                WorkflowCommandProcessor.MAX_COMMANDS + 1, empty)));
        assertEquals(Code.INVALID_ARGUMENT, tooMany.code());
    }

    @Test
    void rejectsInvalidCommandAttributes() {
        HistoryException missingId =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        List.of(
                                                WorkflowCommand.of(
                                                        WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                                        Map.of(
                                                                HistoryFields.ACTIVITY_TYPE,
                                                                "Payment")))));
        assertEquals(Code.INVALID_ARGUMENT, missingId.code());

        Map<String, Object> missingType = new LinkedHashMap<>();
        missingType.put(HistoryFields.ACTIVITY_ID, "act-1");
        HistoryException typeError =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        List.of(
                                                WorkflowCommand.of(
                                                        WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                                        missingType))));
        assertEquals(Code.INVALID_ARGUMENT, typeError.code());

        Map<String, Object> negativeTimeout = scheduleAttributes("act-1");
        negativeTimeout.put(HistoryFields.START_TO_CLOSE_TIMEOUT_MS, -1);
        HistoryException timeoutError =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        List.of(
                                                WorkflowCommand.of(
                                                        WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                                        negativeTimeout))));
        assertEquals(Code.INVALID_ARGUMENT, timeoutError.code());

        HistoryException duplicateId =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        List.of(
                                                WorkflowCommand.of(
                                                        WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                                        scheduleAttributes("act-1")),
                                                WorkflowCommand.of(
                                                        WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                                        scheduleAttributes("act-1")))));
        assertEquals(Code.INVALID_ARGUMENT, duplicateId.code());

        HistoryException missingFailure =
                assertThrows(
                        HistoryException.class,
                        () ->
                                WorkflowCommandProcessor.validate(
                                        List.of(
                                                WorkflowCommand.of(
                                                        WorkflowCommands.FAIL_WORKFLOW_EXECUTION,
                                                        Map.of()))));
        assertEquals(Code.INVALID_ARGUMENT, missingFailure.code());

        WorkflowCommandProcessor.validate(
                List.of(
                        WorkflowCommand.of(
                                WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                scheduleAttributes("act-1"))));
    }

    private static Map<String, Object> scheduleAttributes(String activityId) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put(HistoryFields.ACTIVITY_ID, activityId);
        attributes.put(HistoryFields.ACTIVITY_TYPE, "Payment");
        return attributes;
    }

    @Test
    void appliesScheduleActivityAndCompleteCommands() {
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        TaskToken token =
                new TaskToken(
                        TaskToken.KIND_WORKFLOW_TASK,
                        namespaceId,
                        "wf-1",
                        runId,
                        2,
                        3,
                        1,
                        null,
                        UUID.randomUUID(),
                        "orders",
                        "normal:wf:0");
        ExecutionRecord execution =
                ExecutionRecord.builder()
                        .shardId(1)
                        .namespaceId(namespaceId)
                        .workflowId("wf-1")
                        .runId(runId)
                        .workflowType("OrderWorkflow")
                        .taskQueue("orders")
                        .status(WorkflowStatus.RUNNING)
                        .startTime(now)
                        .nextEventId(3)
                        .build();
        WorkflowState state = new WorkflowState();
        HistoryEvent completed =
                new HistoryEvent(3, now, EventTypes.WORKFLOW_TASK_COMPLETED, "{}");
        state.apply(completed);
        List<HistoryEvent> events = new ArrayList<>(List.of(completed));
        List<ShardTask> tasks = new ArrayList<>();

        Map<String, Object> scheduleAttributes = new LinkedHashMap<>();
        scheduleAttributes.put(HistoryFields.ACTIVITY_ID, "act-1");
        scheduleAttributes.put(HistoryFields.ACTIVITY_TYPE, "Payment");
        WorkflowStatus status =
                WorkflowCommandProcessor.apply(
                        token,
                        execution,
                        state,
                        1,
                        now,
                        events,
                        tasks,
                        List.of(
                                WorkflowCommand.of(
                                        WorkflowCommands.SCHEDULE_ACTIVITY_TASK,
                                        scheduleAttributes)));
        assertNull(status);
        assertEquals(4, events.get(1).eventId());
        assertEquals(EventTypes.ACTIVITY_TASK_SCHEDULED, events.get(1).eventType());
        assertEquals(1, tasks.size());
        assertNotNull(state.findByScheduledEventId(4));

        Map<String, Object> completeAttributes = new LinkedHashMap<>();
        completeAttributes.put(HistoryFields.RESULT, Map.of("ok", true));
        status =
                WorkflowCommandProcessor.apply(
                        token,
                        execution,
                        state,
                        1,
                        now,
                        events,
                        tasks,
                        List.of(
                                WorkflowCommand.of(
                                        WorkflowCommands.COMPLETE_WORKFLOW_EXECUTION,
                                        completeAttributes)));
        assertEquals(WorkflowStatus.COMPLETED, status);
        assertEquals(5, events.get(2).eventId());
        assertEquals(EventTypes.WORKFLOW_EXECUTION_COMPLETED, events.get(2).eventType());
        assertEquals(
                Map.of("result", Map.of("ok", true)),
                Json.readMap(events.get(2).dataJson()));
    }
}
