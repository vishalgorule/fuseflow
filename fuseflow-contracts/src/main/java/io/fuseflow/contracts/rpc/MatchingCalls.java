package io.fuseflow.contracts.rpc;

import io.fuseflow.contracts.matching.ActivityTaskRequest;
import io.fuseflow.contracts.matching.QueryTaskRequest;
import io.fuseflow.contracts.matching.WorkflowTaskRequest;
import io.fuseflow.contracts.model.StickyAttributes;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Request and response payloads used by the internal matching gRPC contract.
 */
public final class MatchingCalls {

    private MatchingCalls() {
    }

    public record PollWorkflowTask(
            UUID namespaceId,
            String taskQueue,
            Integer partition,
            String identity,
            String buildId,
            StickyAttributes stickyAttributes,
            boolean queryOnly,
            long timeoutMs) {
    }

    public record PollActivityTask(
            UUID namespaceId,
            String taskQueue,
            Integer partition,
            String identity,
            String buildId,
            long timeoutMs) {
    }

    public record Ack(
            UUID namespaceId,
            String queueName,
            String partitionKey,
            UUID taskId,
            String kind) {
    }

    public record TaskQueue(UUID namespaceId, String queueName) {
    }

    public record UpdateRateLimit(UUID namespaceId, String queueName, Integer rateLimitOpsPerSec) {
    }

    public record UpdateVersioningRules(UUID namespaceId, String queueName, Map<String, Object> body) {
    }

    public record TaskQueueList(List<Object> taskQueues) {
    }

    public record Rebalance(Map<String, Object> input) {
    }

    public record RebalanceResult(Map<String, Object> result) {
    }

    public record EnqueueWorkflow(WorkflowTaskRequest request) {
    }

    public record EnqueueActivity(ActivityTaskRequest request) {
    }

    public record EnqueueQuery(QueryTaskRequest request) {
    }
}
