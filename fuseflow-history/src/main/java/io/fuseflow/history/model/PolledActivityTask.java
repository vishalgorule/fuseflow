package io.fuseflow.history.model;

import java.util.UUID;

/**
 * Activity task delivered to a worker. The shard owner already recorded ActivityTaskStarted.
 */
public record PolledActivityTask(
        String taskToken,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String workflowType,
        String activityId,
        String activityType,
        String taskQueue,
        Object input,
        int attempt,
        long scheduledEventId,
        long startedEventId,
        long startToCloseTimeoutMs,
        long scheduleToCloseTimeoutMs,
        long heartbeatTimeoutMs,
        String retryPolicyJson) {
}
