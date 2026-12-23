package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.Optional;
import java.util.UUID;

/**
 * Optional archival storage. Writes are idempotent by (namespace_id, workflow_id, run_id).
 */
public interface ArchivalStore {

    void archiveHistory(UUID namespaceId, String workflowId, UUID runId, byte[] historyJsonl);

    void archiveVisibility(UUID namespaceId, String workflowId, UUID runId, VisibilityRecord record);

    Optional<byte[]> getArchivedHistory(UUID namespaceId, String workflowId, UUID runId);
}
