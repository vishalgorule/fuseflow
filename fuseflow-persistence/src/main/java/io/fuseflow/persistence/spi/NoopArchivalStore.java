package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.Optional;
import java.util.UUID;

/**
 * No-op archival store used when archival is disabled.
 */
public final class NoopArchivalStore implements ArchivalStore {

    @Override
    public void archiveHistory(
            UUID namespaceId, String workflowId, UUID runId, byte[] historyJsonl) {
    }

    @Override
    public void archiveVisibility(
            UUID namespaceId, String workflowId, UUID runId, VisibilityRecord record) {
    }

    @Override
    public Optional<byte[]> getArchivedHistory(UUID namespaceId, String workflowId, UUID runId) {
        return Optional.empty();
    }
}
