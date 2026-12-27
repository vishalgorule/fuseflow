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
     * on retry. {@code archivalUri} is the namespace archive target, or null to use the store
     * default.
     */
    String archiveHistory(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            byte[] historyJsonl);

    String archiveVisibility(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            VisibilityRecord record);

    Optional<byte[]> getArchivedHistory(String objectUri);
}
