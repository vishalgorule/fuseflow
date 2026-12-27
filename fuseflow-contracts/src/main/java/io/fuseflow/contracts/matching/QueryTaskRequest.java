package io.fuseflow.contracts.matching;

import java.util.UUID;

/** Transient query task request sent to a workflow task queue. */
public record QueryTaskRequest(
        UUID namespaceId,
        String queueName,
        String workflowId,
        UUID runId,
        String queryId,
        String queryType,
        Object queryArgs,
        boolean strong) {
}
