package io.fuseflow.contracts.model;

import java.time.Instant;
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
        String retryPolicyJson,
        long scheduleToStartTimeoutMs,
        Instant scheduledTime,
        Instant startedTime,
        Object heartbeatDetails,
        String workflowTaskQueue,
        boolean cancelRequested,
        String idempotencyKey) {

    public PolledActivityTask(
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
        this(
                taskToken,
                namespaceId,
                workflowId,
                runId,
                workflowType,
                activityId,
                activityType,
                taskQueue,
                input,
                attempt,
                scheduledEventId,
                startedEventId,
                startToCloseTimeoutMs,
                scheduleToCloseTimeoutMs,
                heartbeatTimeoutMs,
                retryPolicyJson,
                0,
                null,
                null,
                null,
                null,
                false,
                null);
    }
}
