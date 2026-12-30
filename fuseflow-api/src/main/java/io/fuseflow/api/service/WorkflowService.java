package io.fuseflow.api.service;

import io.fuseflow.api.client.HistoryClient;
import io.fuseflow.api.commands.WorkflowCommands;
import io.fuseflow.api.helper.PayloadLimits;
import io.fuseflow.api.helper.RequestParsing;
import io.fuseflow.api.helper.SystemNamespaces;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.model.QueryWorkflowResult;
import io.fuseflow.contracts.model.SignalWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.UpdateWorkflowRequest;
import io.fuseflow.contracts.model.UpdateWorkflowResult;
import io.fuseflow.contracts.model.WorkflowDescription;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.VisibilityPage;

import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Workflow operations shared by REST controllers and gRPC services. The service validates input,
 * resolves the namespace, and calls the history service.
 */
@Service
public class WorkflowService {

    private static final long DEFAULT_WORKFLOW_TASK_TIMEOUT_MS = 10_000;

    private final HistoryClient historyClient;
    private final NamespaceService namespaceService;

    public WorkflowService(HistoryClient historyClient, NamespaceService namespaceService) {
        this.historyClient = historyClient;
        this.namespaceService = namespaceService;
    }

    public StartWorkflowResult start(String namespaceName, WorkflowCommands.Start command) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (command == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Start request body is required");
        }
        PayloadLimits.check(command.input(), "input");
        SystemNamespaces.requireStartAllowed(namespace, command.identity());
        return historyClient.startWorkflow(startRequest(namespace, command));
    }

    public StartWorkflowResult signalWithStart(
            String namespaceName, String workflowId, WorkflowCommands.SignalWithStart command) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (command == null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Signal-with-start request body is required");
        }
        PayloadLimits.check(command.input(), "input");
        PayloadLimits.check(command.signalInput(), "signalInput");
        SystemNamespaces.requireStartAllowed(namespace, command.identity());
        StartWorkflowRequest start =
                StartWorkflowRequest.builder()
                        .namespaceId(namespace.namespaceId())
                        .workflowId(workflowId)
                        .workflowType(command.workflowType())
                        .taskQueue(command.taskQueue())
                        .input(command.input())
                        .workflowExecutionTimeoutMs(
                                executionTimeout(command.workflowExecutionTimeoutMs()))
                        .workflowRunTimeoutMs(runTimeout(command.workflowRunTimeoutMs()))
                        .workflowTaskTimeoutMs(taskTimeout(command.workflowTaskTimeoutMs()))
                        .requestId(command.requestId())
                        .memo(command.memo())
                        .searchAttributes(command.searchAttributes())
                        .reusePolicy(
                                RequestParsing.parseReusePolicy(command.workflowIdReusePolicy()))
                        .conflictPolicy(
                                RequestParsing.parseConflictPolicy(
                                        command.workflowIdConflictPolicy()))
                        .identity(command.identity())
                        .buildId(command.buildId())
                        .build();
        return historyClient.signalWithStart(
                start, command.signalName(), command.signalInput());
    }

    public WorkflowDescription describe(String namespaceName, String workflowId, String runId) {
        Namespace namespace = namespaceService.require(namespaceName);
        return historyClient.describeWorkflow(
                namespace.namespaceId(), workflowId, RequestParsing.parseUuidOrNull(runId));
    }

    public WorkflowHistory history(
            String namespaceName,
            String workflowId,
            String runId,
            String nextPageToken,
            Long fromEventId,
            Integer maxBytes,
            boolean waitForNewEvent) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (maxBytes != null && maxBytes < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "maxBytes must not be negative");
        }
        long from = fromEventId == null ? parseNextPageToken(nextPageToken) : fromEventId;
        return historyClient.getHistory(
                namespace.namespaceId(),
                workflowId,
                RequestParsing.parseUuidOrNull(runId),
                from,
                maxBytes == null ? 0 : maxBytes,
                waitForNewEvent);
    }

    public void delete(String namespaceName, String workflowId, String runId) {
        Namespace namespace = namespaceService.require(namespaceName);
        historyClient.deleteWorkflow(
                namespace.namespaceId(), workflowId, RequestParsing.parseUuidOrNull(runId));
    }

    public WorkflowHistory historyForTask(String taskToken, String nextPageToken) {
        return historyClient.getWorkflowTaskHistory(taskToken, nextPageToken);
    }

    public VisibilityPage list(
            String namespaceName,
            String query,
            int pageSize,
            String nextPageToken,
            String orderBy) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (pageSize < 1 || pageSize > 1_000) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "pageSize must be in range 1..1000");
        }
        return historyClient.listWorkflows(
                namespace.namespaceId(), query, orderBy, nextPageToken, pageSize);
    }

    public long count(String namespaceName, String query) {
        Namespace namespace = namespaceService.require(namespaceName);
        return historyClient.countWorkflows(namespace.namespaceId(), query);
    }

    public void terminate(
            String namespaceName, String workflowId, WorkflowCommands.Terminate command) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (command != null) {
            PayloadLimits.check(command.details(), "details");
        }
        historyClient.terminateWorkflow(
                namespace.namespaceId(),
                workflowId,
                command == null ? null : RequestParsing.parseUuidOrNull(command.runId()),
                command == null ? null : command.reason(),
                command == null ? null : command.details(),
                command == null ? null : command.identity());
    }

    public void signal(
            String namespaceName, String workflowId, WorkflowCommands.Signal command) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (command == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Signal request body is required");
        }
        PayloadLimits.check(command.input(), "input");
        historyClient.signalWorkflow(
                new SignalWorkflowRequest(
                        namespace.namespaceId(),
                        workflowId,
                        RequestParsing.parseUuidOrNull(command.runId()),
                        command.signalName(),
                        command.input(),
                        command.requestId(),
                        command.identity()));
    }

    public void cancel(
            String namespaceName, String workflowId, WorkflowCommands.Cancel command) {
        Namespace namespace = namespaceService.require(namespaceName);
        String cause =
                command == null
                        ? null
                        : command.cause() != null ? command.cause() : command.reason();
        historyClient.requestCancelWorkflow(
                namespace.namespaceId(),
                workflowId,
                command == null ? null : RequestParsing.parseUuidOrNull(command.runId()),
                cause,
                command == null ? null : command.identity());
    }

    public QueryWorkflowResult query(
            String namespaceName, String workflowId, WorkflowCommands.Query command) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (command == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Query request body is required");
        }
        PayloadLimits.check(command.args(), "args");
        return historyClient.queryWorkflow(
                namespace.namespaceId(),
                workflowId,
                RequestParsing.parseUuidOrNull(command.runId()),
                command.queryType(),
                command.args(),
                command.consistency(),
                command.queryRejectCondition(),
                Duration.ofMillis(timeout(command.timeoutMs(), "query timeout")));
    }

    public UpdateWorkflowResult update(
            String namespaceName, String workflowId, WorkflowCommands.Update command) {
        Namespace namespace = namespaceService.require(namespaceName);
        if (command == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Update request body is required");
        }
        String updateName =
                command.updateName() != null ? command.updateName() : command.updateType();
        PayloadLimits.check(command.input(), "input");
        return historyClient.updateWorkflow(
                new UpdateWorkflowRequest(
                        namespace.namespaceId(),
                        workflowId,
                        RequestParsing.parseUuidOrNull(command.runId()),
                        command.updateId(),
                        updateName,
                        command.input(),
                        command.waitForStage(),
                        Duration.ofMillis(timeout(command.timeoutMs(), "update timeout"))));
    }

    private static StartWorkflowRequest startRequest(
            Namespace namespace, WorkflowCommands.Start command) {
        return StartWorkflowRequest.builder()
                .namespaceId(namespace.namespaceId())
                .workflowId(command.workflowId())
                .workflowType(command.workflowType())
                .taskQueue(command.taskQueue())
                .input(command.input())
                .workflowExecutionTimeoutMs(
                        executionTimeout(command.workflowExecutionTimeoutMs()))
                .workflowRunTimeoutMs(runTimeout(command.workflowRunTimeoutMs()))
                .workflowTaskTimeoutMs(taskTimeout(command.workflowTaskTimeoutMs()))
                .requestId(command.requestId())
                .memo(command.memo())
                .searchAttributes(command.searchAttributes())
                .reusePolicy(RequestParsing.parseReusePolicy(command.workflowIdReusePolicy()))
                .conflictPolicy(
                        RequestParsing.parseConflictPolicy(command.workflowIdConflictPolicy()))
                .identity(command.identity())
                .buildId(command.buildId())
                .build();
    }

    private static long executionTimeout(Long value) {
        if (value == null) {
            return 0;
        }
        if (value < 0) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "workflowExecutionTimeoutMs must not be negative");
        }
        return value;
    }

    private static long runTimeout(Long value) {
        if (value == null) {
            return 0;
        }
        if (value < 0) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "workflowRunTimeoutMs must not be negative");
        }
        return value;
    }

    private static long taskTimeout(Long value) {
        if (value == null || value == 0) {
            return DEFAULT_WORKFLOW_TASK_TIMEOUT_MS;
        }
        if (value < 0) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "workflowTaskTimeoutMs must not be negative");
        }
        return value;
    }

    private static long timeout(Long value, String name) {
        if (value == null || value <= 0) {
            return 10_000;
        }
        return value;
    }

    private static long parseNextPageToken(String nextPageToken) {
        if (nextPageToken == null || nextPageToken.isBlank()) {
            return 0;
        }
        try {
            return Long.parseLong(nextPageToken);
        } catch (NumberFormatException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid nextPageToken");
        }
    }
}
