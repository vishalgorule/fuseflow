package io.fuseflow.history.model;

import java.util.UUID;

/**
 * Task queue metadata plus backlog summary.
 */
public record TaskQueueDescription(
        UUID namespaceId,
        String name,
        int partitionCount,
        Integer rateLimitOpsPerSec,
        String versioningJson,
        long readyBacklog,
        long dispatchedBacklog) {
}
