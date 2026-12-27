package io.fuseflow.contracts.matching;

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
        String retryPolicyJson,
        long scheduleToStartTimeoutMs,
        String idempotencyKey) {

    public ActivityTaskRequest(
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
            String retryPolicyJson,
            long scheduleToStartTimeoutMs) {
        this(
                namespaceId,
                queueName,
                workflowId,
                runId,
                workflowType,
                activityId,
                activityType,
                input,
                scheduledEventId,
                attempt,
                startToCloseTimeoutMs,
                scheduleToCloseTimeoutMs,
                heartbeatTimeoutMs,
                retryPolicyJson,
                scheduleToStartTimeoutMs,
                null);
    }

    public ActivityTaskRequest(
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
        this(
                namespaceId,
                queueName,
                workflowId,
                runId,
                workflowType,
                activityId,
                activityType,
                input,
                scheduledEventId,
                attempt,
                startToCloseTimeoutMs,
                scheduleToCloseTimeoutMs,
                heartbeatTimeoutMs,
                retryPolicyJson,
                0,
                null);
    }
}
