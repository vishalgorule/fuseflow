package io.fuseflow.contracts.matching;

import java.util.UUID;

/**
 * Parameters for enqueueing a workflow task on a task queue.
 */
public record WorkflowTaskRequest(
        UUID namespaceId,
        String queueName,
        String workflowId,
        UUID runId,
        long scheduledEventId,
        int attempt,
        String stickyQueueName,
        long stickyScheduleToStartTimeoutMs,
        long previousStartedEventId,
        long workflowTaskTimeoutMs,
        String buildId) {

    public WorkflowTaskRequest(
            UUID namespaceId,
            String queueName,
            String workflowId,
            UUID runId,
            long scheduledEventId,
            int attempt) {
        this(namespaceId, queueName, workflowId, runId, scheduledEventId, attempt, null, 0, 0, 10_000, null);
    }

    public WorkflowTaskRequest(
            UUID namespaceId,
            String queueName,
            String workflowId,
            UUID runId,
            long scheduledEventId,
            int attempt,
            String stickyQueueName,
            long stickyScheduleToStartTimeoutMs,
            long previousStartedEventId,
            long workflowTaskTimeoutMs) {
        this(
                namespaceId,
                queueName,
                workflowId,
                runId,
                scheduledEventId,
                attempt,
                stickyQueueName,
                stickyScheduleToStartTimeoutMs,
                previousStartedEventId,
                workflowTaskTimeoutMs,
                null);
    }
}
