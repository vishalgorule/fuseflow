package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Lookup row for archived history and visibility records.
 */
public record ArchiveIndexRecord(
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String namespaceName,
        String historyUri,
        String visibilityUri,
        Instant archivedAt) {
}
