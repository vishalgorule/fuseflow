package io.fuseflow.api.grpc;

import com.google.protobuf.ByteString;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.api.support.RequestParsing;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.history.model.WorkflowDescription;
import io.fuseflow.history.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.Namespace;

import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.UUID;

/**
 * gRPC WorkflowService calls for M2: start, describe, get history, and terminate.
 */
@Service
public class WorkflowGrpcService
        extends io.fuseflow.api.v1.WorkflowServiceGrpc.WorkflowServiceImplBase {

    private final NamespaceLookup namespaceLookup;
    private final HistoryEngine engine;

    public WorkflowGrpcService(NamespaceLookup namespaceLookup, HistoryEngine engine) {
        this.namespaceLookup = namespaceLookup;
        this.engine = engine;
    }

    @Override
    public void startWorkflowExecution(
            io.fuseflow.api.v1.StartWorkflowExecutionRequest request,
            StreamObserver<io.fuseflow.api.v1.StartWorkflowExecutionResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            long taskTimeout = request.getWorkflowTaskTimeoutMs();
            if (taskTimeout < 0) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Timeouts must not be negative");
            }
            if (taskTimeout == 0) {
                taskTimeout = 10_000;
            }
            Map<String, Object> memo = GrpcSupport.parseJsonMap(request.getMemo());
            Map<String, Object> searchAttributes =
                    GrpcSupport.parseJsonMap(request.getSearchAttributes());
            StartWorkflowRequest startRequest =
                    StartWorkflowRequest.builder()
                            .namespaceId(namespace.namespaceId())
                            .workflowId(request.getWorkflowId())
                            .workflowType(request.getWorkflowType())
                            .taskQueue(request.getTaskQueue())
                            .input(GrpcSupport.parseJsonBytes(request.getInput()))
                            .workflowExecutionTimeoutMs(request.getWorkflowExecutionTimeoutMs())
                            .workflowRunTimeoutMs(request.getWorkflowRunTimeoutMs())
                            .workflowTaskTimeoutMs(taskTimeout)
                            .requestId(GrpcSupport.blankToNull(request.getRequestId()))
                            .memo(memo)
                            .searchAttributes(searchAttributes)
                            .reusePolicy(
                                    RequestParsing.parseReusePolicy(
                                            request.getWorkflowIdReusePolicy()))
                            .conflictPolicy(
                                    RequestParsing.parseConflictPolicy(
                                            request.getWorkflowIdConflictPolicy()))
                            .identity(GrpcSupport.blankToNull(request.getIdentity()))
                            .buildId(GrpcSupport.blankToNull(request.getBuildId()))
                            .build();
            StartWorkflowResult result = engine.startWorkflow(startRequest);
            responseObserver.onNext(
                    io.fuseflow.api.v1.StartWorkflowExecutionResponse.newBuilder()
                            .setNamespace(namespace.name())
                            .setWorkflowId(result.workflowId())
                            .setRunId(result.runId().toString())
                            .setStarted(result.started())
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void describeWorkflowExecution(
            io.fuseflow.api.v1.DescribeWorkflowExecutionRequest request,
            StreamObserver<io.fuseflow.api.v1.DescribeWorkflowExecutionResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            io.fuseflow.api.v1.WorkflowExecution execution = request.getExecution();
            WorkflowDescription description =
                    engine.describeWorkflow(
                            namespace.namespaceId(),
                            execution.getWorkflowId(),
                            GrpcSupport.uuidOrNull(execution.getRunId()));
            io.fuseflow.api.v1.DescribeWorkflowExecutionResponse.Builder response =
                    io.fuseflow.api.v1.DescribeWorkflowExecutionResponse.newBuilder()
                            .setNamespace(namespace.name())
                            .setWorkflowId(description.workflowId())
                            .setRunId(description.runId().toString())
                            .setWorkflowType(description.workflowType())
                            .setTaskQueue(description.taskQueue())
                            .setStatus(description.status().name())
                            .setStartTime(GrpcSupport.timestamp(description.startTime()))
                            .setHistoryLength(description.historyLength());
            if (description.closeTime() != null) {
                response.setCloseTime(GrpcSupport.timestamp(description.closeTime()));
            }
            if (description.buildId() != null) {
                response.setBuildId(description.buildId());
            }
            if (description.memoJson() != null) {
                response.setMemoJson(ByteString.copyFromUtf8(description.memoJson()));
            }
            if (description.searchAttributesJson() != null) {
                response.setSearchAttributesJson(
                        ByteString.copyFromUtf8(description.searchAttributesJson()));
            }
            if (description.pendingWorkflowTask() != null) {
                WorkflowDescription.PendingWorkflowTask pending =
                        description.pendingWorkflowTask();
                response.setPendingWorkflowTask(
                        io.fuseflow.api.v1.PendingWorkflowTask.newBuilder()
                                .setScheduledEventId(pending.scheduledEventId())
                                .setStartedEventId(pending.startedEventId())
                                .setAttempt(pending.attempt())
                                .setTaskQueue(pending.taskQueue() == null ? "" : pending.taskQueue())
                                .setStarted(pending.started())
                                .build());
            }
            for (WorkflowDescription.PendingActivity activity : description.pendingActivities()) {
                response.addPendingActivities(
                        io.fuseflow.api.v1.PendingActivity.newBuilder()
                                .setActivityId(activity.activityId())
                                .setActivityType(activity.activityType())
                                .setTaskQueue(
                                        activity.taskQueue() == null ? "" : activity.taskQueue())
                                .setAttempt(activity.attempt())
                                .setScheduledEventId(activity.scheduledEventId())
                                .setStartedEventId(activity.startedEventId())
                                .setStarted(activity.started())
                                .build());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void getWorkflowExecutionHistory(
            io.fuseflow.api.v1.GetWorkflowExecutionHistoryRequest request,
            StreamObserver<io.fuseflow.api.v1.GetWorkflowExecutionHistoryResponse>
                    responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            if (request.getPageSize() < 0 || request.getPageSize() > 1_000) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "page_size must be in range 1..1000");
            }
            if (request.getMaxBytes() < 0) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "max_bytes must not be negative");
            }
            io.fuseflow.api.v1.WorkflowExecution execution = request.getExecution();
            long fromEventId =
                    request.getFromEventId() > 0
                            ? request.getFromEventId()
                            : GrpcSupport.parsePageToken(request.getNextPageToken());
            WorkflowHistory history =
                    engine.getHistory(
                            namespace.namespaceId(),
                            execution.getWorkflowId(),
                            GrpcSupport.uuidOrNull(execution.getRunId()),
                            fromEventId,
                            request.getMaxBytes());
            io.fuseflow.api.v1.GetWorkflowExecutionHistoryResponse.Builder response =
                    io.fuseflow.api.v1.GetWorkflowExecutionHistoryResponse.newBuilder();
            for (HistoryEvent event : history.events()) {
                response.addEvents(
                        io.fuseflow.api.v1.HistoryEvent.newBuilder()
                                .setEventId(event.eventId())
                                .setEventTime(GrpcSupport.timestamp(event.eventTime()))
                                .setEventType(event.eventType())
                                .setData(
                                        ByteString.copyFromUtf8(
                                                event.dataJson() == null ? "{}" : event.dataJson()))
                                .build());
            }
            if (history.nextPageToken() != null) {
                response.setNextPageToken(history.nextPageToken());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void terminateWorkflowExecution(
            io.fuseflow.api.v1.TerminateWorkflowExecutionRequest request,
            StreamObserver<io.fuseflow.api.v1.TerminateWorkflowExecutionResponse>
                    responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            engine.terminateWorkflow(
                    namespace.namespaceId(),
                    request.getWorkflowId(),
                    GrpcSupport.uuidOrNull(request.getRunId()),
                    GrpcSupport.blankToNull(request.getReason()),
                    GrpcSupport.parseJsonBytes(request.getDetails()),
                    GrpcSupport.blankToNull(request.getIdentity()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.TerminateWorkflowExecutionResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }
}
