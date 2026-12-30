package io.fuseflow.contracts.rpc;

import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.WorkflowCommand;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Request and response payloads used by the internal history gRPC contract.
 */
public final class HistoryCalls {

    private HistoryCalls() {
    }

    public record DescribeWorkflow(UUID namespaceId, String workflowId, UUID runId) {
    }

    public record GetHistory(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            int maxBytes,
            boolean waitForNewEvent) {
    }

    public record DeleteWorkflow(UUID namespaceId, String workflowId, UUID runId) {
    }

    public record GetWorkflowTaskHistory(String taskToken, String nextPageToken) {
    }

    public record SignalWithStart(
            io.fuseflow.contracts.model.StartWorkflowRequest start,
            String signalName,
            Object signalInput) {
    }

    public record RequestCancel(
            UUID namespaceId, String workflowId, UUID runId, String cause, String identity) {
    }

    public record QueryWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String queryType,
            Object queryArgs,
            String consistency,
            String queryRejectCondition,
            long timeoutMs) {
    }

    public record RespondQueryTaskCompleted(String queryId, Object result, Object failure) {
    }

    public record TerminateWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String reason,
            Object details,
            String identity) {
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

    public record AcceptPolledWorkflowTask(
            MatchingTask task, PollWorkflowTaskRequest request) {
    }

    public record AcceptPolledActivityTask(
            MatchingTask task, PollActivityTaskRequest request) {
    }

    public record RespondWorkflowTaskCompleted(
            String taskToken, List<WorkflowCommand> commands, String identity, StickyAttributes sticky) {
    }

    public record RespondWorkflowTaskFailed(
            String taskToken, String cause, Object failure, String identity) {
    }

    public record PollActivityTask(
            UUID namespaceId,
            String taskQueue,
            Integer partition,
            String identity,
            String buildId,
            long timeoutMs) {
    }

    public record RespondActivityTaskCompleted(String taskToken, Object result) {
    }

    public record RespondActivityTaskFailed(String taskToken, Object failure, String identity) {
    }

    public record RespondActivityTaskCanceled(String taskToken, Object details, String identity) {
    }

    public record RecordActivityTaskHeartbeat(String taskToken, Object details) {
    }

    public record RespondActivityTaskCompletedById(
            UUID namespaceId, String workflowId, UUID runId, String activityId, Object result) {
    }

    public record RespondActivityTaskFailedById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object failure,
            String identity) {
    }

    public record RespondActivityTaskCanceledById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object details,
            String identity) {
    }

    public record UpdateWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String updateId,
            String updateName,
            Object input,
            String waitForStage,
            long timeoutMs) {
    }

    public record PurgeRun(UUID namespaceId, String workflowId, UUID runId, boolean allowOpen) {
    }

    public record TaskQueue(UUID namespaceId, String queueName) {
    }

    public record Rebalance(Map<String, Object> input) {
    }

    public record PurgeResult(boolean purged) {
    }

    public record NamespaceRef(UUID namespaceId, String namespaceName) {
    }

    public record CountResult(long count) {
    }

    public record VisibilityQueryCall(
            UUID namespaceId,
            String query,
            String orderBy,
            String nextPageToken,
            int pageSize) {
    }

    public record NameRef(String name) {
    }

    public record RebalanceResult(Map<String, Object> result) {
    }
}
