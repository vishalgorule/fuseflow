package io.fuseflow.history.model;

import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Strongly consistent workflow description read from the execution store.
 */
public record WorkflowDescription(
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String workflowType,
        String taskQueue,
        WorkflowStatus status,
        Instant startTime,
        Instant closeTime,
        long historyLength,
        String buildId,
        String memoJson,
        String searchAttributesJson,
        PendingWorkflowTask pendingWorkflowTask,
        List<PendingActivity> pendingActivities,
        boolean cancelRequested,
        List<PendingChild> pendingChildren,
        List<PendingTimer> pendingTimers,
        List<PendingUpdate> pendingUpdates) {

    public WorkflowDescription {
        pendingActivities = pendingActivities == null ? List.of() : List.copyOf(pendingActivities);
        pendingChildren = pendingChildren == null ? List.of() : List.copyOf(pendingChildren);
        pendingTimers = pendingTimers == null ? List.of() : List.copyOf(pendingTimers);
        pendingUpdates = pendingUpdates == null ? List.of() : List.copyOf(pendingUpdates);
    }

    public record PendingWorkflowTask(
            long scheduledEventId, long startedEventId, int attempt, String taskQueue, boolean started) {
    }

    public record PendingActivity(
            String activityId,
            String activityType,
            String taskQueue,
            int attempt,
            long scheduledEventId,
            long startedEventId,
            boolean started) {
    }

    public record PendingChild(
            String childWorkflowId,
            String workflowType,
            String taskQueue,
            String parentClosePolicy,
            boolean started,
            UUID runId) {
    }

    public record PendingTimer(String timerId, Instant fireAt) {
    }

    public record PendingUpdate(String updateId, String name, String status) {
    }
}
