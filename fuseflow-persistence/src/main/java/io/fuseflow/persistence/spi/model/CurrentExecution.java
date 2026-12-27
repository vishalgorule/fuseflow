package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.WorkflowStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Current run pointer for a workflow id.
 */
public record CurrentExecution(
        int shardId,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        WorkflowStatus status,
        long dbRecordVersion,
        Instant updatedAt) {
}
