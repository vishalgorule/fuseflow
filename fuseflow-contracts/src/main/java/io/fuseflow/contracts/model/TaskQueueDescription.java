package io.fuseflow.contracts.model;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Task queue metadata, pollers, and backlog summary.
 */
public record TaskQueueDescription(
        UUID namespaceId,
        String name,
        int partitionCount,
        Integer rateLimitOpsPerSec,
        String versioningJson,
        long readyBacklog,
        long dispatchedBacklog,
        List<PollerInfo> pollers,
        Instant oldestReadyAt,
        boolean noPollerAlert) {

    public TaskQueueDescription(
            UUID namespaceId,
            String name,
            int partitionCount,
            Integer rateLimitOpsPerSec,
            String versioningJson,
            long readyBacklog,
            long dispatchedBacklog) {
        this(
                namespaceId,
                name,
                partitionCount,
                rateLimitOpsPerSec,
                versioningJson,
                readyBacklog,
                dispatchedBacklog,
                List.of(),
                null,
                false);
    }

    public record PollerInfo(
            String identity,
            String buildId,
            boolean sticky,
            String partitionKey,
            Instant lastAccess) {
    }
}
