package io.fuseflow.history.engine;

import io.fuseflow.contracts.model.WorkerVersioningRules;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.util.UUID;

/**
 * Resolves worker versioning rules for workflow tasks. Rules are read from task queue metadata;
 * malformed stored rules are treated as NONE so a bad row cannot block workflow progress.
 */
final class WorkflowVersioning {

    record Resolution(String buildId, boolean versioned) {
    }

    private WorkflowVersioning() {
    }

    static WorkerVersioningRules rules(
            MetadataStore metadataStore, UUID namespaceId, String taskQueue) {
        TaskQueueMetadata metadata = metadataStore.getTaskQueue(namespaceId, taskQueue);
        if (metadata == null || metadata.versioningJson() == null) {
            return WorkerVersioningRules.none();
        }
        try {
            return WorkerVersioningRules.parse(metadata.versioningJson());
        } catch (RuntimeException e) {
            return WorkerVersioningRules.none();
        }
    }

    static Resolution resolve(
            MetadataStore metadataStore,
            UUID namespaceId,
            String workflowId,
            String taskQueue,
            String currentBuildId) {
        WorkerVersioningRules rules = rules(metadataStore, namespaceId, taskQueue);
        if (!rules.enabled()) {
            return new Resolution(null, false);
        }
        String resolved = rules.resolveBuildId(workflowId, currentBuildId);
        if (resolved == null || resolved.isBlank()) {
            return new Resolution(null, false);
        }
        return new Resolution(resolved.trim(), true);
    }
}
