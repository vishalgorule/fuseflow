package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.history.json.Json;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.HistoryEvent;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class WorkflowStateTest {

    @Test
    void snapshotRestoresStartedWorkflowTaskTimeAndActivities() {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        Instant taskStartedAt = base.plusSeconds(10);
        Instant activityStartedAt = base.plusSeconds(20);

        WorkflowState state = new WorkflowState();
        state.apply(
                event(
                        1,
                        base,
                        EventTypes.WORKFLOW_TASK_SCHEDULED,
                        Map.of(HistoryFields.TASK_QUEUE, "orders", HistoryFields.ATTEMPT, 1)));
        state.apply(
                event(
                        2,
                        taskStartedAt,
                        EventTypes.WORKFLOW_TASK_STARTED,
                        Map.of(HistoryFields.ATTEMPT, 1, HistoryFields.IDENTITY, "worker-1")));
        state.apply(
                event(
                        3,
                        base.plusSeconds(15),
                        EventTypes.ACTIVITY_TASK_SCHEDULED,
                        Map.of(
                                HistoryFields.ACTIVITY_ID, "act-1",
                                HistoryFields.ACTIVITY_TYPE, "Payment",
                                HistoryFields.TASK_QUEUE, "orders")));
        state.apply(
                event(
                        4,
                        activityStartedAt,
                        EventTypes.ACTIVITY_TASK_STARTED,
                        Map.of(
                                HistoryFields.SCHEDULED_EVENT_ID, 3,
                                HistoryFields.ATTEMPT, 1)));

        String snapshot = state.toSnapshotJson();
        WorkflowState restored =
                WorkflowState.from(
                        new ExecutionLoad(
                                null,
                                new ExecutionSnapshot(4, snapshot, activityStartedAt),
                                List.of()));

        WorkflowState.OpenWorkflowTask open = restored.openWorkflowTask();
        assertNotNull(open);
        assertTrue(open.started());
        assertEquals(2, open.startedEventId());
        assertEquals(taskStartedAt, open.startedTime());
        assertEquals(1, open.attempt());

        WorkflowState.PendingActivity activity = restored.findByScheduledEventId(3);
        assertNotNull(activity);
        assertEquals("act-1", activity.activityId());
        assertEquals("Payment", activity.activityType());
        assertEquals(1, activity.attempt());
        assertTrue(activity.started());
        assertEquals(4, activity.startedEventId());
    }

    @Test
    void clearRemovesOpenTaskAndPendingActivities() {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        WorkflowState state = new WorkflowState();
        state.apply(
                event(
                        1,
                        now,
                        EventTypes.WORKFLOW_TASK_SCHEDULED,
                        Map.of(HistoryFields.TASK_QUEUE, "orders", HistoryFields.ATTEMPT, 1)));
        state.apply(
                event(
                        2,
                        now,
                        EventTypes.ACTIVITY_TASK_SCHEDULED,
                        Map.of(
                                HistoryFields.ACTIVITY_ID, "act-1",
                                HistoryFields.ACTIVITY_TYPE, "Payment",
                                HistoryFields.TASK_QUEUE, "orders")));

        state.clear();

        assertFalse(state.hasOpenWorkflowTask());
        assertNull(state.openWorkflowTask());
        assertTrue(state.pendingActivities().isEmpty());
        assertTrue(state.pendingActivityIds().isEmpty());
    }

    private static HistoryEvent event(
            long eventId, Instant time, String type, Map<String, Object> data) {
        return new HistoryEvent(eventId, time, type, Json.write(new LinkedHashMap<>(data)));
    }
}
