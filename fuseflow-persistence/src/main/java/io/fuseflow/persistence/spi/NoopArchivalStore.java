package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.Optional;
import java.util.UUID;

/**
 * No-op archival store used when archival is disabled.
 */
public final class NoopArchivalStore implements ArchivalStore {

    @Override
    public String archiveHistory(
            UUID namespaceId,
            String namespaceName,
            String workflowId,
            UUID runId,
            byte[] historyJsonl) {
        return "noop://" + namespaceName + "/" + workflowId + "/" + runId + "/history.jsonl";
    }

    @Override
    public String archiveVisibility(
            UUID namespaceId,
            String namespaceName,
            String workflowId,
            UUID runId,
            VisibilityRecord record) {
        return "noop://" + namespaceName + "/" + workflowId + "/" + runId + "/visibility.json";
    }

    @Override
    public Optional<byte[]> getArchivedHistory(
            UUID namespaceId, String namespaceName, String workflowId, UUID runId) {
        return Optional.empty();
    }
}
