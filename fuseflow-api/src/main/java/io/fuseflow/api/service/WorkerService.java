package io.fuseflow.api.service;

import io.fuseflow.api.client.HistoryClient;
import io.fuseflow.api.commands.WorkerCommands;
import io.fuseflow.api.helper.PayloadLimits;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.persistence.spi.model.Namespace;

import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Worker poll and respond operations shared by REST and gRPC adapters.
 */
@Service
public class WorkerService {

    private static final long MAX_POLL_TIMEOUT_MS = 20_000;

    private final HistoryClient historyClient;
    private final NamespaceService namespaceService;

    public WorkerService(HistoryClient historyClient, NamespaceService namespaceService) {
        this.historyClient = historyClient;
        this.namespaceService = namespaceService;
    }

    public Optional<PolledWorkflowTask> pollWorkflowTask(
            String namespaceName, WorkerCommands.PollWorkflow command) {
        Namespace namespace = requireNamespace(namespaceName);
        validatePoll(command == null ? null : command.taskQueue());
        return historyClient.pollWorkflowTask(
                new PollWorkflowTaskRequest(
                        namespace.namespaceId(),
                        command.taskQueue(),
                        command.partition(),
                        command.identity(),
                        command.buildId(),
                        command.stickyAttributes(),
                        Boolean.TRUE.equals(command.queryOnly()),
                        Duration.ofMillis(pollTimeoutMs(command.timeoutMs()))));
    }

    public void respondWorkflowTaskCompleted(
            String namespaceName, WorkerCommands.RespondWorkflow command) {
        requireNamespaceIfPresent(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.commands(), "commands");
        historyClient.respondWorkflowTaskCompleted(
                command.taskToken(),
                command.commands() == null ? List.of() : command.commands(),
                command.identity(),
                command.stickyAttributes());
    }

    public void respondQueryTaskCompleted(
            String namespaceName, WorkerCommands.RespondQuery command) {
        requireNamespaceIfPresent(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.result(), "result");
        PayloadLimits.check(command.failure(), "failure");
        historyClient.respondQueryTaskCompleted(
                command.queryId(), command.result(), command.failure());
    }

    public void respondWorkflowTaskFailed(
            String namespaceName, WorkerCommands.FailWorkflow command) {
        requireNamespaceIfPresent(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.failure(), "failure");
        historyClient.respondWorkflowTaskFailed(
                command.taskToken(), command.cause(), command.failure(), command.identity());
    }

    public Optional<PolledActivityTask> pollActivityTask(
            String namespaceName, WorkerCommands.PollActivity command) {
        Namespace namespace = requireNamespace(namespaceName);
        validatePoll(command == null ? null : command.taskQueue());
        return historyClient.pollActivityTask(
                new PollActivityTaskRequest(
                        namespace.namespaceId(),
                        command.taskQueue(),
                        command.partition(),
                        command.identity(),
                        command.buildId(),
                        Duration.ofMillis(pollTimeoutMs(command.timeoutMs()))));
    }

    public void respondActivityTaskCompleted(
            String namespaceName, WorkerCommands.CompleteActivity command) {
        requireNamespaceIfPresent(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.result(), "result");
        historyClient.respondActivityTaskCompleted(command.taskToken(), command.result());
    }

    public void respondActivityTaskFailed(
            String namespaceName, WorkerCommands.FailActivity command) {
        requireNamespaceIfPresent(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.failure(), "failure");
        historyClient.respondActivityTaskFailed(
                command.taskToken(), command.failure(), command.identity());
    }

    public void respondActivityTaskCanceled(
            String namespaceName, WorkerCommands.CancelActivity command) {
        requireNamespaceIfPresent(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.details(), "details");
        historyClient.respondActivityTaskCanceled(
                command.taskToken(), command.details(), command.identity());
    }

    public boolean recordActivityTaskHeartbeat(
            String namespaceName, WorkerCommands.Heartbeat command) {
        requireNamespaceIfPresent(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.details(), "details");
        return historyClient.recordActivityTaskHeartbeat(
                command.taskToken(), command.details());
    }

    public void respondActivityTaskCompletedById(
            String namespaceName, WorkerCommands.CompleteActivityById command) {
        Namespace namespace = requireNamespace(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.result(), "result");
        historyClient.respondActivityTaskCompletedById(
                namespace.namespaceId(),
                command.workflowId(),
                command.runId(),
                command.activityId(),
                command.result());
    }

    public void respondActivityTaskFailedById(
            String namespaceName, WorkerCommands.FailActivityById command) {
        Namespace namespace = requireNamespace(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.failure(), "failure");
        historyClient.respondActivityTaskFailedById(
                namespace.namespaceId(),
                command.workflowId(),
                command.runId(),
                command.activityId(),
                command.failure(),
                command.identity());
    }

    public void respondActivityTaskCanceledById(
            String namespaceName, WorkerCommands.CancelActivityById command) {
        Namespace namespace = requireNamespace(namespaceName);
        requireBody(command);
        PayloadLimits.check(command.details(), "details");
        historyClient.respondActivityTaskCanceledById(
                namespace.namespaceId(),
                command.workflowId(),
                command.runId(),
                command.activityId(),
                command.details(),
                command.identity());
    }

    private Namespace requireNamespace(String namespaceName) {
        return namespaceService.require(namespaceName);
    }

    private void requireNamespaceIfPresent(String namespaceName) {
        if (namespaceName != null && !namespaceName.isBlank()) {
            namespaceService.require(namespaceName);
        }
    }

    private static void validatePoll(String taskQueue) {
        if (taskQueue == null || taskQueue.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "taskQueue is required");
        }
    }

    private static void requireBody(Object command) {
        if (command == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
    }

    private static long pollTimeoutMs(Long timeoutMs) {
        return timeoutMs == null ? 0 : Math.max(0, Math.min(timeoutMs, MAX_POLL_TIMEOUT_MS));
    }
}
