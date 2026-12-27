package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.Optional;
import java.util.UUID;

/**
 * No-op archival store used when archival is disabled. Writes fail so retention never deletes a
 * run that could not be archived.
 */
public final class NoopArchivalStore implements ArchivalStore {

    @Override
    public String archiveHistory(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            byte[] historyJsonl) {
        throw new ArchivalException("Archival store is not configured");
    }

    @Override
    public String archiveVisibility(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            VisibilityRecord record) {
        throw new ArchivalException("Archival store is not configured");
    }

    @Override
    public Optional<byte[]> getArchivedHistory(String objectUri) {
        return Optional.empty();
    }
}
