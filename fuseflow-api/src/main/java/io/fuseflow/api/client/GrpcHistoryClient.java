package io.fuseflow.api.client;

import io.fuseflow.api.metrics.TracePropagationInterceptor;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.QueryWorkflowResult;
import io.fuseflow.contracts.model.SignalWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.UpdateWorkflowRequest;
import io.fuseflow.contracts.model.UpdateWorkflowResult;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.model.WorkflowDescription;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.contracts.rpc.HistoryCalls;
import io.fuseflow.contracts.rpc.InternalRpc;
import io.fuseflow.contracts.rpc.InternalApiCalls;
import io.fuseflow.internal.v1.HistoryServiceGrpc;
import io.fuseflow.internal.v1.InternalCallRequest;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.persistence.spi.model.VisibilityPage;

import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * gRPC implementation of {@link HistoryClient}. It never uses history stores directly.
 */
public final class GrpcHistoryClient implements HistoryClient, AutoCloseable {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(20);

    private final ManagedChannel channel;
    private final HistoryServiceGrpc.HistoryServiceBlockingStub stub;
    private final Duration rpcTimeout;

    public GrpcHistoryClient(ManagedChannel channel, Duration rpcTimeout) {
        this.channel = channel;
        this.stub =
                HistoryServiceGrpc.newBlockingStub(channel)
                        .withInterceptors(new TracePropagationInterceptor());
        this.rpcTimeout = rpcTimeout == null ? DEFAULT_TIMEOUT : rpcTimeout;
    }

    @Override
    public StartWorkflowResult startWorkflow(StartWorkflowRequest request) {
        return call("startWorkflow", request, StartWorkflowResult.class);
    }

    @Override
    public StartWorkflowResult signalWithStart(
            StartWorkflowRequest start, String signalName, Object signalInput) {
        return call(
                "signalWithStart",
                new HistoryCalls.SignalWithStart(start, signalName, signalInput),
                StartWorkflowResult.class);
    }

    @Override
    public WorkflowDescription describeWorkflow(
            UUID namespaceId, String workflowId, UUID runId) {
        return call(
                "describeWorkflow",
                new HistoryCalls.DescribeWorkflow(namespaceId, workflowId, runId),
                WorkflowDescription.class);
    }

    @Override
    public WorkflowHistory getHistory(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            int maxBytes,
            boolean waitForNewEvent) {
        return call(
                "getHistory",
                new HistoryCalls.GetHistory(
                        namespaceId,
                        workflowId,
                        runId,
                        fromEventId,
                        maxBytes,
                        waitForNewEvent),
                WorkflowHistory.class,
                waitForNewEvent
                        ? rpcTimeout.plusSeconds(25)
                        : rpcTimeout);
    }

    @Override
    public void deleteWorkflow(UUID namespaceId, String workflowId, UUID runId) {
        call(
                "deleteWorkflow",
                new HistoryCalls.DeleteWorkflow(namespaceId, workflowId, runId),
                null);
    }

    @Override
    public WorkflowHistory getWorkflowTaskHistory(String taskToken, String nextPageToken) {
        return call(
                "getWorkflowTaskHistory",
                new HistoryCalls.GetWorkflowTaskHistory(taskToken, nextPageToken),
                WorkflowHistory.class);
    }

    @Override
    public void signalWorkflow(SignalWorkflowRequest request) {
        call("signalWorkflow", request, null);
    }

    @Override
    public void requestCancelWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String cause,
            String identity) {
        call(
                "requestCancelWorkflow",
                new HistoryCalls.RequestCancel(
                        namespaceId, workflowId, runId, cause, identity),
                null);
    }

    @Override
    public QueryWorkflowResult queryWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String queryType,
            Object queryArgs,
            String consistency,
            String queryRejectCondition,
            Duration timeout) {
        long timeoutMs = timeout == null ? 10_000 : timeout.toMillis();
        return call(
                "queryWorkflow",
                new HistoryCalls.QueryWorkflow(
                        namespaceId,
                        workflowId,
                        runId,
                        queryType,
                        queryArgs,
                        consistency,
                        queryRejectCondition,
                        timeoutMs),
                QueryWorkflowResult.class,
                rpcTimeout.plusMillis(Math.max(0, timeoutMs)));
    }

    @Override
    public void respondQueryTaskCompleted(String queryId, Object result, Object failure) {
        call(
                "respondQueryTaskCompleted",
                new HistoryCalls.RespondQueryTaskCompleted(queryId, result, failure),
                null);
    }

    @Override
    public UpdateWorkflowResult updateWorkflow(UpdateWorkflowRequest request) {
        long timeoutMs = request.timeout() == null ? 10_000 : request.timeout().toMillis();
        return call(
                "updateWorkflow",
                new HistoryCalls.UpdateWorkflow(
                        request.namespaceId(),
                        request.workflowId(),
                        request.runId(),
                        request.updateId(),
                        request.updateName(),
                        request.input(),
                        request.waitForStage(),
                        timeoutMs),
                UpdateWorkflowResult.class,
                rpcTimeout.plusMillis(Math.max(0, timeoutMs)));
    }

    @Override
    public void terminateWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String reason,
            Object details,
            String identity) {
        call(
                "terminateWorkflow",
                new HistoryCalls.TerminateWorkflow(
                        namespaceId, workflowId, runId, reason, details, identity),
                null);
    }

    @Override
    public Optional<PolledWorkflowTask> pollWorkflowTask(PollWorkflowTaskRequest request) {
        long timeoutMs = request.timeout() == null ? 0 : request.timeout().toMillis();
        PolledWorkflowTask task =
                call(
                        "pollWorkflowTask",
                        new HistoryCalls.PollWorkflowTask(
                                request.namespaceId(),
                                request.taskQueue(),
                                request.partition(),
                                request.identity(),
                                request.buildId(),
                                request.stickyAttributes(),
                                request.queryOnly(),
                                timeoutMs),
                        PolledWorkflowTask.class,
                        rpcTimeout.plusMillis(Math.max(0, timeoutMs)));
        return Optional.ofNullable(task);
    }

    @Override
    public void respondWorkflowTaskCompleted(
            String taskToken,
            List<WorkflowCommand> commands,
            String identity,
            StickyAttributes stickyAttributes) {
        call(
                "respondWorkflowTaskCompleted",
                new HistoryCalls.RespondWorkflowTaskCompleted(
                        taskToken, commands, identity, stickyAttributes),
                null);
    }

    @Override
    public void respondWorkflowTaskFailed(
            String taskToken, String cause, Object failure, String identity) {
        call(
                "respondWorkflowTaskFailed",
                new HistoryCalls.RespondWorkflowTaskFailed(
                        taskToken, cause, failure, identity),
                null);
    }

    @Override
    public Optional<PolledActivityTask> pollActivityTask(PollActivityTaskRequest request) {
        long timeoutMs = request.timeout() == null ? 0 : request.timeout().toMillis();
        PolledActivityTask task =
                call(
                        "pollActivityTask",
                        new HistoryCalls.PollActivityTask(
                                request.namespaceId(),
                                request.taskQueue(),
                                request.partition(),
                                request.identity(),
                                request.buildId(),
                                timeoutMs),
                        PolledActivityTask.class,
                        rpcTimeout.plusMillis(Math.max(0, timeoutMs)));
        return Optional.ofNullable(task);
    }

    @Override
    public void respondActivityTaskCompleted(String taskToken, Object result) {
        call(
                "respondActivityTaskCompleted",
                new HistoryCalls.RespondActivityTaskCompleted(taskToken, result),
                null);
    }

    @Override
    public void respondActivityTaskFailed(String taskToken, Object failure, String identity) {
        call(
                "respondActivityTaskFailed",
                new HistoryCalls.RespondActivityTaskFailed(taskToken, failure, identity),
                null);
    }

    @Override
    public void respondActivityTaskCanceled(String taskToken, Object details, String identity) {
        call(
                "respondActivityTaskCanceled",
                new HistoryCalls.RespondActivityTaskCanceled(taskToken, details, identity),
                null);
    }

    @Override
    public boolean recordActivityTaskHeartbeat(String taskToken, Object details) {
        Boolean result =
                call(
                        "recordActivityTaskHeartbeat",
                        new HistoryCalls.RecordActivityTaskHeartbeat(taskToken, details),
                        Boolean.class);
        return Boolean.TRUE.equals(result);
    }

    @Override
    public void respondActivityTaskCompletedById(
            UUID namespaceId, String workflowId, UUID runId, String activityId, Object result) {
        call(
                "respondActivityTaskCompletedById",
                new HistoryCalls.RespondActivityTaskCompletedById(
                        namespaceId, workflowId, runId, activityId, result),
                null);
    }

    @Override
    public void respondActivityTaskFailedById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object failure,
            String identity) {
        call(
                "respondActivityTaskFailedById",
                new HistoryCalls.RespondActivityTaskFailedById(
                        namespaceId, workflowId, runId, activityId, failure, identity),
                null);
    }

    @Override
    public void respondActivityTaskCanceledById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object details,
            String identity) {
        call(
                "respondActivityTaskCanceledById",
                new HistoryCalls.RespondActivityTaskCanceledById(
                        namespaceId, workflowId, runId, activityId, details, identity),
                null);
    }

    @Override
    public boolean purgeRun(
            UUID namespaceId, String workflowId, UUID runId, boolean allowOpen) {
        HistoryCalls.PurgeResult result =
                call(
                        "purgeRun",
                        new HistoryCalls.PurgeRun(namespaceId, workflowId, runId, allowOpen),
                        HistoryCalls.PurgeResult.class);
        return result != null && result.purged();
    }

    @Override
    public long countOpenExecutions(UUID namespaceId) {
        HistoryCalls.CountResult result =
                call(
                        "countOpenExecutions",
                        new HistoryCalls.NamespaceRef(namespaceId, null),
                        HistoryCalls.CountResult.class);
        return result == null ? 0 : result.count();
    }

    @Override
    public void cleanupNamespace(UUID namespaceId, String namespaceName) {
        call(
                "cleanupNamespace",
                new HistoryCalls.NamespaceRef(namespaceId, namespaceName),
                null,
                Duration.ofMinutes(2));
    }

    @Override
    public VisibilityPage listWorkflows(
            UUID namespaceId,
            String query,
            String orderBy,
            String nextPageToken,
            int pageSize) {
        return call(
                "listWorkflows",
                new HistoryCalls.VisibilityQueryCall(
                        namespaceId, query, orderBy, nextPageToken, pageSize),
                VisibilityPage.class);
    }

    @Override
    public long countWorkflows(UUID namespaceId, String query) {
        HistoryCalls.CountResult result =
                call(
                        "countWorkflows",
                        new HistoryCalls.VisibilityQueryCall(
                                namespaceId, query, null, null, 0),
                        HistoryCalls.CountResult.class);
        return result == null ? 0 : result.count();
    }

    @Override
    public boolean isSearchAttributeInUse(String name) {
        Boolean result =
                call(
                        "isSearchAttributeInUse",
                        new HistoryCalls.NameRef(name),
                        Boolean.class);
        return Boolean.TRUE.equals(result);
    }

    private <T> T call(String operation, Object payload, Class<T> type) {
        return call(operation, payload, type, rpcTimeout);
    }

    private <T> T call(String operation, Object payload, Class<T> type, Duration timeout) {
        InternalCallResponse response;
        try {
            InternalCallRequest request = InternalRpc.request(operation, payload);
            response =
                    stub.withDeadlineAfter(
                                    Math.max(1, timeout.toMillis()), TimeUnit.MILLISECONDS)
                            .call(request);
        } catch (StatusRuntimeException e) {
            throw InternalRpc.toRuntime(e);
        }
        if (type == null) {
            return null;
        }
        return InternalRpc.decode(response, type);
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
