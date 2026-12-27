package io.fuseflow.contracts.model;

import java.time.Duration;
import java.util.UUID;

/**
 * Worker long-poll request for a workflow task partition or the worker sticky queue.
 */
public record PollWorkflowTaskRequest(
        UUID namespaceId,
        String taskQueue,
        Integer partition,
        String identity,
        String buildId,
        StickyAttributes stickyAttributes,
        boolean queryOnly,
        Duration timeout) {
}
