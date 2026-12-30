package io.fuseflow.api.commands;

import java.util.Map;

/**
 * Commands accepted by the workflow API service. REST and gRPC adapters build these records.
 */
public final class WorkflowCommands {

    private WorkflowCommands() {
    }

    public record Start(
            String workflowId,
            String workflowType,
            String taskQueue,
            Object input,
            Long workflowExecutionTimeoutMs,
            Long workflowRunTimeoutMs,
            Long workflowTaskTimeoutMs,
            String workflowIdReusePolicy,
            String workflowIdConflictPolicy,
            String requestId,
            Map<String, Object> memo,
            Map<String, Object> searchAttributes,
            String identity,
            String buildId) {
    }

    public record Signal(
            String runId,
            String signalName,
            Object input,
            String requestId,
            String identity) {
    }

    public record SignalWithStart(
            String workflowType,
            String taskQueue,
            Object input,
            Long workflowExecutionTimeoutMs,
            Long workflowRunTimeoutMs,
            Long workflowTaskTimeoutMs,
            String workflowIdReusePolicy,
            String workflowIdConflictPolicy,
            String requestId,
            Map<String, Object> memo,
            Map<String, Object> searchAttributes,
            String identity,
            String buildId,
            String signalName,
            Object signalInput) {
    }

    public record Cancel(String runId, String cause, String reason, String identity) {
    }

    public record Query(
            String runId,
            String queryType,
            Object args,
            String consistency,
            String queryRejectCondition,
            Long timeoutMs) {
    }

    public record Update(
            String runId,
            String updateId,
            String updateName,
            String updateType,
            Object input,
            String waitForStage,
            Long timeoutMs) {
    }

    public record Terminate(String runId, String reason, Object details, String identity) {
    }
}
