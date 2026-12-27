package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.Optional;
import java.util.UUID;

/**
 * Optional archival storage. Writes are idempotent by (namespace_id, workflow_id, run_id).
 */
public interface ArchivalStore {

    /**
     * Writes history JSONL and returns the object URI. Implementations must overwrite the same key
     * on retry.
     */
    String archiveHistory(
            UUID namespaceId,
            String namespaceName,
            String workflowId,
            UUID runId,
            byte[] historyJsonl);

    String archiveVisibility(
            UUID namespaceId,
            String namespaceName,
            String workflowId,
            UUID runId,
            VisibilityRecord record);

    Optional<byte[]> getArchivedHistory(
            UUID namespaceId, String namespaceName, String workflowId, UUID runId);
}
