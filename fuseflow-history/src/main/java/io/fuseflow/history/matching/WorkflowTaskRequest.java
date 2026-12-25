package io.fuseflow.history.matching;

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
        int attempt) {
}
