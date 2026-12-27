package io.fuseflow.contracts.model;

import java.time.Duration;
import java.util.UUID;

/**
 * Worker long-poll request for an activity task partition.
 */
public record PollActivityTaskRequest(
        UUID namespaceId,
        String taskQueue,
        Integer partition,
        String identity,
        String buildId,
        Duration timeout) {
}
