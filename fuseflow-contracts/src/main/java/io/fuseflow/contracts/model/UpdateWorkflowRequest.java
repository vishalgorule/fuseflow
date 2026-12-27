package io.fuseflow.contracts.model;

import java.time.Duration;
import java.util.UUID;

/** Update request with wait stage ACCEPTED or COMPLETED. */
public record UpdateWorkflowRequest(
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String updateId,
        String updateName,
        Object input,
        String waitForStage,
        Duration timeout) {
}
