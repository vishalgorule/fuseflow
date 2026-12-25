package io.fuseflow.history.matching;

import java.util.UUID;

/**
 * Parameters for enqueueing an activity task on a task queue.
 */
public record ActivityTaskRequest(
        UUID namespaceId,
        String queueName,
        String workflowId,
        UUID runId,
        String workflowType,
        String activityId,
        String activityType,
        Object input,
        long scheduledEventId,
        int attempt,
        long startToCloseTimeoutMs,
        long scheduleToCloseTimeoutMs,
        long heartbeatTimeoutMs,
        String retryPolicyJson) {
}
