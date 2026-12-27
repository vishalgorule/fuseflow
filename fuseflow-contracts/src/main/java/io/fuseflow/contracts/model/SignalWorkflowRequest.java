package io.fuseflow.contracts.model;

import java.util.UUID;

/** Signal input delivered to a running workflow. */
public record SignalWorkflowRequest(
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String signalName,
        Object input,
        String requestId,
        String identity) {
}
