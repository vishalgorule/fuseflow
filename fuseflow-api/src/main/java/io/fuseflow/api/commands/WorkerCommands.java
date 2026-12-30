package io.fuseflow.api.commands;

import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.WorkflowCommand;

import java.util.List;
import java.util.UUID;

/**
 * Worker poll and respond commands shared by REST and gRPC adapters.
 */
public final class WorkerCommands {

    private WorkerCommands() {
    }

    public record PollWorkflow(
            String taskQueue,
            String identity,
            Long timeoutMs,
            Integer partition,
            String buildId,
            StickyAttributes stickyAttributes,
            Boolean queryOnly) {
    }

    public record PollActivity(
            String taskQueue,
            String identity,
            Long timeoutMs,
            Integer partition,
            String buildId) {
    }

    public record RespondWorkflow(
            String taskToken,
            String identity,
            List<WorkflowCommand> commands,
            StickyAttributes stickyAttributes) {
    }

    public record RespondQuery(String queryId, Object result, Object failure) {
    }

    public record FailWorkflow(
            String taskToken, String cause, Object failure, String identity) {
    }

    public record CompleteActivity(String taskToken, Object result) {
    }

    public record FailActivity(String taskToken, Object failure, String identity) {
    }

    public record CancelActivity(String taskToken, Object details, String identity) {
    }

    public record Heartbeat(String taskToken, Object details) {
    }

    public record CompleteActivityById(
            String workflowId, UUID runId, String activityId, Object result) {
    }

    public record FailActivityById(
            String workflowId,
            UUID runId,
            String activityId,
            Object failure,
            String identity) {
    }

    public record CancelActivityById(
            String workflowId,
            UUID runId,
            String activityId,
            Object details,
            String identity) {
    }
}
