package io.fuseflow.contracts.model;

import java.util.UUID;

/**
 * Result of a start request. {@code started} is false when a request id or conflict policy
 * returned an existing run.
 */
public record StartWorkflowResult(UUID namespaceId, String workflowId, UUID runId, boolean started) {
}
