package io.fuseflow.api.grpc;

import com.google.protobuf.ByteString;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.api.support.SystemNamespaces;
import io.fuseflow.api.support.RequestParsing;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.model.PollActivityTaskRequest;
import io.fuseflow.history.model.PollWorkflowTaskRequest;
import io.fuseflow.history.model.QueryWorkflowResult;
import io.fuseflow.history.model.SignalWorkflowRequest;
import io.fuseflow.history.model.UpdateWorkflowRequest;
import io.fuseflow.history.model.UpdateWorkflowResult;
import io.fuseflow.history.model.PolledActivityTask;
import io.fuseflow.history.model.PolledWorkflowTask;
import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.history.model.StickyAttributes;
import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.history.model.WorkflowCommand;
import io.fuseflow.history.model.WorkflowDescription;
import io.fuseflow.history.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.Namespace;

import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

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
            SystemNamespaces.requireStartAllowed(
                    namespace, GrpcSupport.blankToNull(request.getIdentity()));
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
            response.setCancelRequested(description.cancelRequested());
            for (WorkflowDescription.PendingChild child : description.pendingChildren()) {
                io.fuseflow.api.v1.PendingChild.Builder builder =
                        io.fuseflow.api.v1.PendingChild.newBuilder()
                                .setChildWorkflowId(child.childWorkflowId())
                                .setWorkflowType(
                                        child.workflowType() == null ? "" : child.workflowType())
                                .setTaskQueue(child.taskQueue() == null ? "" : child.taskQueue())
                                .setParentClosePolicy(
                                        child.parentClosePolicy() == null
                                                ? ""
                                                : child.parentClosePolicy())
                                .setStarted(child.started());
                if (child.runId() != null) {
                    builder.setRunId(child.runId().toString());
                }
                response.addPendingChildren(builder.build());
            }
            for (WorkflowDescription.PendingTimer timer : description.pendingTimers()) {
                io.fuseflow.api.v1.PendingTimer.Builder builder =
                        io.fuseflow.api.v1.PendingTimer.newBuilder().setTimerId(timer.timerId());
                if (timer.fireAt() != null) {
                    builder.setFireAt(GrpcSupport.timestamp(timer.fireAt()));
                }
                response.addPendingTimers(builder.build());
            }
            for (WorkflowDescription.PendingUpdate update : description.pendingUpdates()) {
                response.addPendingUpdates(
                        io.fuseflow.api.v1.PendingUpdateInfo.newBuilder()
                                .setUpdateId(update.updateId())
                                .setName(update.name() == null ? "" : update.name())
                                .setStatus(update.status() == null ? "" : update.status())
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
            response.setArchived(history.archived());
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

    @Override
    public void pollWorkflowTaskQueue(
            io.fuseflow.api.v1.PollWorkflowTaskQueueRequest request,
            StreamObserver<io.fuseflow.api.v1.PollWorkflowTaskQueueResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            StickyAttributes sticky = null;
            if (request.hasStickyAttributes()) {
                sticky =
                        new StickyAttributes(
                                request.getStickyAttributes().getTaskQueue(),
                                request.getStickyAttributes().getScheduleToStartTimeoutMs());
            }
            Integer partition =
                    request.hasPartition() ? request.getPartition() : null;
            PollWorkflowTaskRequest pollRequest =
                    new PollWorkflowTaskRequest(
                            namespace.namespaceId(),
                            request.getTaskQueue(),
                            partition,
                            request.getIdentity(),
                            GrpcSupport.blankToNull(request.getBuildId()),
                            sticky,
                            request.getQueryOnly(),
                            pollTimeout());
            PolledWorkflowTask task = engine.pollWorkflowTask(pollRequest).orElse(null);
            if (task == null) {
                responseObserver.onNext(
                        io.fuseflow.api.v1.PollWorkflowTaskQueueResponse.newBuilder().build());
                responseObserver.onCompleted();
                return;
            }
            io.fuseflow.api.v1.PollWorkflowTaskQueueResponse.Builder response =
                    io.fuseflow.api.v1.PollWorkflowTaskQueueResponse.newBuilder()
                            .setTaskToken(task.taskToken() == null ? "" : task.taskToken())
                            .setWorkflowExecution(
                                    io.fuseflow.api.v1.WorkflowExecution.newBuilder()
                                            .setWorkflowId(task.workflowId())
                                            .setRunId(task.runId().toString())
                                            .build())
                            .setWorkflowType(task.workflowType() == null ? "" : task.workflowType())
                            .setTaskQueue(nullToEmpty(task.taskQueue()))
                            .setCancelRequested(task.cancelRequested());
            if (task.query() != null) {
                io.fuseflow.api.v1.QueryTask.Builder query =
                        io.fuseflow.api.v1.QueryTask.newBuilder()
                                .setQueryId(task.query().queryId())
                                .setQueryType(task.query().queryType())
                                .setStrong(task.query().strong());
                if (task.query().queryArgs() != null) {
                    query.setQueryArgs(GrpcSupport.jsonBytes(task.query().queryArgs()));
                }
                response.setQuery(query.build());
            } else {
                io.fuseflow.api.v1.WorkflowTaskInfo.Builder taskInfo =
                        io.fuseflow.api.v1.WorkflowTaskInfo.newBuilder()
                                .setScheduledEventId(task.scheduledEventId())
                                .setStartedEventId(task.startedEventId())
                                .setAttempt(task.attempt())
                                .setTaskQueue(nullToEmpty(task.taskQueue()))
                                .setSticky(task.sticky());
                if (task.scheduledTime() != null) {
                    taskInfo.setScheduledTime(GrpcSupport.timestamp(task.scheduledTime()));
                }
                if (task.startedTime() != null) {
                    taskInfo.setStartedTime(GrpcSupport.timestamp(task.startedTime()));
                }
                response.setWorkflowTask(taskInfo.build())
                        .setPreviousStartedEventId(task.previousStartedEventId())
                        .setHistoryLength(task.historyLength());
            }
            for (PolledWorkflowTask.PendingUpdate update : task.pendingUpdates()) {
                io.fuseflow.api.v1.PendingUpdate.Builder pendingUpdate =
                        io.fuseflow.api.v1.PendingUpdate.newBuilder()
                                .setUpdateId(update.updateId())
                                .setName(update.name() == null ? "" : update.name());
                if (update.input() != null) {
                    pendingUpdate.setInput(GrpcSupport.jsonBytes(update.input()));
                }
                if (update.requestId() != null) {
                    pendingUpdate.setRequestId(update.requestId());
                }
                response.addPendingUpdates(pendingUpdate.build());
            }
            if (task.stickyQueueName() != null) {
                response.setStickyQueueName(task.stickyQueueName());
            }
            if (task.nextPageToken() != null) {
                response.setNextPageToken(task.nextPageToken());
            }
            for (HistoryEvent event : task.history()) {
                response.addHistory(GrpcSupport.event(event));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void getWorkflowTaskHistory(
            io.fuseflow.api.v1.GetWorkflowTaskHistoryRequest request,
            StreamObserver<io.fuseflow.api.v1.HistoryChunk> responseObserver) {
        try {
            String pageToken = request.getNextPageToken();
            do {
                WorkflowHistory history =
                        engine.getWorkflowTaskHistory(request.getTaskToken(), pageToken);
                io.fuseflow.api.v1.HistoryChunk.Builder chunk =
                        io.fuseflow.api.v1.HistoryChunk.newBuilder();
                for (HistoryEvent event : history.events()) {
                    chunk.addEvents(GrpcSupport.event(event));
                }
                if (history.nextPageToken() != null) {
                    chunk.setNextPageToken(history.nextPageToken());
                }
                responseObserver.onNext(chunk.build());
                pageToken = history.nextPageToken();
            } while (pageToken != null && !pageToken.isBlank());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondWorkflowTaskCompleted(
            io.fuseflow.api.v1.RespondWorkflowTaskCompletedRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondWorkflowTaskCompletedResponse>
                    responseObserver) {
        try {
            List<WorkflowCommand> commands = new ArrayList<>();
            for (io.fuseflow.api.v1.WorkerCommand command : request.getCommandsList()) {
                commands.add(
                        WorkflowCommand.of(
                                command.getCommandType(),
                                GrpcSupport.parseJsonMap(command.getAttributes())));
            }
            StickyAttributes sticky = null;
            if (request.hasStickyAttributes()) {
                sticky =
                        new StickyAttributes(
                                request.getStickyAttributes().getTaskQueue(),
                                request.getStickyAttributes().getScheduleToStartTimeoutMs());
            }
            engine.respondWorkflowTaskCompleted(
                    request.getTaskToken(),
                    commands,
                    GrpcSupport.blankToNull(request.getIdentity()),
                    sticky);
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondWorkflowTaskCompletedResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondWorkflowTaskFailed(
            io.fuseflow.api.v1.RespondWorkflowTaskFailedRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondWorkflowTaskFailedResponse>
                    responseObserver) {
        try {
            engine.respondWorkflowTaskFailed(
                    request.getTaskToken(),
                    GrpcSupport.blankToNull(request.getCause()),
                    GrpcSupport.parseJsonBytes(request.getFailure()),
                    GrpcSupport.blankToNull(request.getIdentity()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondWorkflowTaskFailedResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void pollActivityTaskQueue(
            io.fuseflow.api.v1.PollActivityTaskQueueRequest request,
            StreamObserver<io.fuseflow.api.v1.PollActivityTaskQueueResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            Integer partition =
                    request.hasPartition() ? request.getPartition() : null;
            PolledActivityTask task =
                    engine.pollActivityTask(
                                    new PollActivityTaskRequest(
                                            namespace.namespaceId(),
                                            request.getTaskQueue(),
                                            partition,
                                            request.getIdentity(),
                                            GrpcSupport.blankToNull(request.getBuildId()),
                                            pollTimeout()))
                            .orElse(null);
            if (task == null) {
                responseObserver.onNext(
                        io.fuseflow.api.v1.PollActivityTaskQueueResponse.newBuilder().build());
                responseObserver.onCompleted();
                return;
            }
            io.fuseflow.api.v1.PollActivityTaskQueueResponse.Builder response =
                    io.fuseflow.api.v1.PollActivityTaskQueueResponse.newBuilder()
                            .setTaskToken(task.taskToken())
                            .setWorkflowExecution(
                                    io.fuseflow.api.v1.WorkflowExecution.newBuilder()
                                            .setWorkflowId(task.workflowId())
                                            .setRunId(task.runId().toString())
                                            .build())
                            .setWorkflowType(nullToEmpty(task.workflowType()))
                            .setActivityId(task.activityId())
                            .setActivityType(task.activityType())
                            .setAttempt(task.attempt())
                            .setStartToCloseTimeoutMs(task.startToCloseTimeoutMs())
                            .setHeartbeatTimeoutMs(task.heartbeatTimeoutMs())
                            .setScheduleToCloseTimeoutMs(task.scheduleToCloseTimeoutMs())
                            .setScheduleToStartTimeoutMs(task.scheduleToStartTimeoutMs())
                            .setWorkflowTaskQueue(nullToEmpty(task.workflowTaskQueue()))
                            .setTaskQueue(nullToEmpty(task.taskQueue()))
                            .setCancelRequested(task.cancelRequested())
                            .setIdempotencyKey(nullToEmpty(task.idempotencyKey()));
            if (task.input() != null) {
                response.setInput(GrpcSupport.jsonBytes(task.input()));
            }
            if (task.retryPolicyJson() != null) {
                response.setRetryPolicy(
                        ByteString.copyFromUtf8(task.retryPolicyJson()));
            }
            if (task.heartbeatDetails() != null) {
                response.setHeartbeatDetails(GrpcSupport.jsonBytes(task.heartbeatDetails()));
            }
            if (task.scheduledTime() != null) {
                response.setScheduledTime(GrpcSupport.timestamp(task.scheduledTime()));
            }
            if (task.startedTime() != null) {
                response.setStartedTime(GrpcSupport.timestamp(task.startedTime()));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void recordActivityTaskHeartbeat(
            io.fuseflow.api.v1.RecordActivityTaskHeartbeatRequest request,
            StreamObserver<io.fuseflow.api.v1.RecordActivityTaskHeartbeatResponse>
                    responseObserver) {
        try {
            boolean cancelRequested =
                    engine.recordActivityTaskHeartbeat(
                            request.getTaskToken(),
                            GrpcSupport.parseJsonBytes(request.getDetails()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RecordActivityTaskHeartbeatResponse.newBuilder()
                            .setCancelRequested(cancelRequested)
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondActivityTaskCompleted(
            io.fuseflow.api.v1.RespondActivityTaskCompletedRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondActivityTaskCompletedResponse>
                    responseObserver) {
        try {
            engine.respondActivityTaskCompleted(
                    request.getTaskToken(),
                    GrpcSupport.parseJsonBytes(request.getResult()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondActivityTaskCompletedResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondActivityTaskFailed(
            io.fuseflow.api.v1.RespondActivityTaskFailedRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondActivityTaskFailedResponse>
                    responseObserver) {
        try {
            engine.respondActivityTaskFailed(
                    request.getTaskToken(),
                    GrpcSupport.parseJsonBytes(request.getFailure()),
                    GrpcSupport.blankToNull(request.getIdentity()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondActivityTaskFailedResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondActivityTaskCanceled(
            io.fuseflow.api.v1.RespondActivityTaskCanceledRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondActivityTaskCanceledResponse>
                    responseObserver) {
        try {
            engine.respondActivityTaskCanceled(
                    request.getTaskToken(),
                    GrpcSupport.parseJsonBytes(request.getDetails()),
                    GrpcSupport.blankToNull(request.getIdentity()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondActivityTaskCanceledResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondActivityTaskCompletedById(
            io.fuseflow.api.v1.RespondActivityTaskCompletedByIdRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondActivityTaskCompletedByIdResponse>
                    responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            engine.respondActivityTaskCompletedById(
                    namespace.namespaceId(),
                    request.getWorkflowId(),
                    GrpcSupport.uuidOrNull(request.getRunId()),
                    request.getActivityId(),
                    GrpcSupport.parseJsonBytes(request.getResult()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondActivityTaskCompletedByIdResponse.newBuilder()
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondActivityTaskFailedById(
            io.fuseflow.api.v1.RespondActivityTaskFailedByIdRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondActivityTaskFailedByIdResponse>
                    responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            engine.respondActivityTaskFailedById(
                    namespace.namespaceId(),
                    request.getWorkflowId(),
                    GrpcSupport.uuidOrNull(request.getRunId()),
                    request.getActivityId(),
                    GrpcSupport.parseJsonBytes(request.getFailure()),
                    GrpcSupport.blankToNull(request.getIdentity()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondActivityTaskFailedByIdResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondActivityTaskCanceledById(
            io.fuseflow.api.v1.RespondActivityTaskCanceledByIdRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondActivityTaskCanceledByIdResponse>
                    responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            engine.respondActivityTaskCanceledById(
                    namespace.namespaceId(),
                    request.getWorkflowId(),
                    GrpcSupport.uuidOrNull(request.getRunId()),
                    request.getActivityId(),
                    GrpcSupport.parseJsonBytes(request.getDetails()),
                    GrpcSupport.blankToNull(request.getIdentity()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondActivityTaskCanceledByIdResponse.newBuilder()
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void describeTaskQueue(
            io.fuseflow.api.v1.DescribeTaskQueueRequest request,
            StreamObserver<io.fuseflow.api.v1.DescribeTaskQueueResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            TaskQueueDescription description =
                    engine.describeTaskQueue(namespace.namespaceId(), request.getTaskQueue());
            io.fuseflow.api.v1.DescribeTaskQueueResponse.Builder response =
                    io.fuseflow.api.v1.DescribeTaskQueueResponse.newBuilder()
                            .setNamespace(namespace.name())
                            .setName(description.name())
                            .setPartitionCount(description.partitionCount())
                            .setReadyBacklog(description.readyBacklog())
                            .setDispatchedBacklog(description.dispatchedBacklog())
                            .setNoPollerAlert(description.noPollerAlert());
            if (description.rateLimitOpsPerSec() != null) {
                response.setRateLimitOpsPerSec(description.rateLimitOpsPerSec());
            }
            if (description.versioningJson() != null) {
                response.setVersioningJson(description.versioningJson());
            }
            if (description.oldestReadyAt() != null) {
                response.setOldestReadyAt(GrpcSupport.timestamp(description.oldestReadyAt()));
            }
            for (TaskQueueDescription.PollerInfo poller : description.pollers()) {
                io.fuseflow.api.v1.PollerInfo.Builder item =
                        io.fuseflow.api.v1.PollerInfo.newBuilder()
                                .setIdentity(nullToEmpty(poller.identity()))
                                .setBuildId(nullToEmpty(poller.buildId()))
                                .setSticky(poller.sticky())
                                .setPartitionKey(nullToEmpty(poller.partitionKey()));
                if (poller.lastAccess() != null) {
                    item.setLastAccess(GrpcSupport.timestamp(poller.lastAccess()));
                }
                response.addPollers(item.build());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    private static Duration pollTimeout() {
        long millis = 20_000;
        Deadline deadline = Context.current().getDeadline();
        if (deadline != null) {
            long remaining = deadline.timeRemaining(TimeUnit.MILLISECONDS);
            millis = Math.min(millis, Math.max(0, remaining));
        }
        return Duration.ofMillis(millis);
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    @Override
    public void signalWorkflowExecution(
            io.fuseflow.api.v1.SignalWorkflowExecutionRequest request,
            StreamObserver<io.fuseflow.api.v1.SignalWorkflowExecutionResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            engine.signalWorkflow(
                    new SignalWorkflowRequest(
                            namespace.namespaceId(),
                            request.getWorkflowId(),
                            GrpcSupport.uuidOrNull(request.getRunId()),
                            request.getSignalName(),
                            GrpcSupport.parseJsonBytes(request.getInput()),
                            GrpcSupport.blankToNull(request.getRequestId()),
                            GrpcSupport.blankToNull(request.getIdentity())));
            responseObserver.onNext(
                    io.fuseflow.api.v1.SignalWorkflowExecutionResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void signalWithStartWorkflowExecution(
            io.fuseflow.api.v1.SignalWithStartWorkflowExecutionRequest request,
            StreamObserver<io.fuseflow.api.v1.SignalWithStartWorkflowExecutionResponse>
                    responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            SystemNamespaces.requireStartAllowed(
                    namespace, GrpcSupport.blankToNull(request.getIdentity()));
            long taskTimeout = request.getWorkflowTaskTimeoutMs();
            if (taskTimeout < 0) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Timeouts must not be negative");
            }
            if (taskTimeout == 0) {
                taskTimeout = 10_000;
            }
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
                            .memo(GrpcSupport.parseJsonMap(request.getMemo()))
                            .searchAttributes(
                                    GrpcSupport.parseJsonMap(request.getSearchAttributes()))
                            .reusePolicy(
                                    RequestParsing.parseReusePolicy(
                                            request.getWorkflowIdReusePolicy()))
                            .conflictPolicy(
                                    RequestParsing.parseConflictPolicy(
                                            request.getWorkflowIdConflictPolicy()))
                            .identity(GrpcSupport.blankToNull(request.getIdentity()))
                            .buildId(GrpcSupport.blankToNull(request.getBuildId()))
                            .build();
            StartWorkflowResult result =
                    engine.signalWithStart(
                            startRequest,
                            request.getSignalName(),
                            GrpcSupport.parseJsonBytes(request.getSignalInput()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.SignalWithStartWorkflowExecutionResponse.newBuilder()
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
    public void requestCancelWorkflowExecution(
            io.fuseflow.api.v1.RequestCancelWorkflowExecutionRequest request,
            StreamObserver<io.fuseflow.api.v1.RequestCancelWorkflowExecutionResponse>
                    responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            engine.requestCancelWorkflow(
                    namespace.namespaceId(),
                    request.getWorkflowId(),
                    GrpcSupport.uuidOrNull(request.getRunId()),
                    GrpcSupport.blankToNull(request.getCause()),
                    GrpcSupport.blankToNull(request.getIdentity()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RequestCancelWorkflowExecutionResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void queryWorkflow(
            io.fuseflow.api.v1.QueryWorkflowRequest request,
            StreamObserver<io.fuseflow.api.v1.QueryWorkflowResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            io.fuseflow.api.v1.WorkflowExecution execution = request.getExecution();
            Duration timeout =
                    request.getTimeoutMs() > 0
                            ? Duration.ofMillis(request.getTimeoutMs())
                            : Duration.ofSeconds(10);
            QueryWorkflowResult result =
                    engine.queryWorkflow(
                            namespace.namespaceId(),
                            execution.getWorkflowId(),
                            GrpcSupport.uuidOrNull(execution.getRunId()),
                            request.getQueryType(),
                            GrpcSupport.parseJsonBytes(request.getQueryArgs()),
                            GrpcSupport.blankToNull(request.getConsistency()),
                            GrpcSupport.blankToNull(request.getQueryRejectCondition()),
                            timeout);
            io.fuseflow.api.v1.QueryWorkflowResponse.Builder response =
                    io.fuseflow.api.v1.QueryWorkflowResponse.newBuilder();
            if (result.result() != null) {
                response.setResult(GrpcSupport.jsonBytes(result.result()));
            }
            if (result.failure() != null) {
                response.setFailure(GrpcSupport.jsonBytes(result.failure()));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void updateWorkflowExecution(
            io.fuseflow.api.v1.UpdateWorkflowExecutionRequest request,
            StreamObserver<io.fuseflow.api.v1.UpdateWorkflowExecutionResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getNamespace());
            io.fuseflow.api.v1.WorkflowExecution execution = request.getExecution();
            Duration timeout =
                    request.getTimeoutMs() > 0
                            ? Duration.ofMillis(request.getTimeoutMs())
                            : Duration.ofSeconds(10);
            UpdateWorkflowResult result =
                    engine.updateWorkflow(
                            new UpdateWorkflowRequest(
                                    namespace.namespaceId(),
                                    execution.getWorkflowId(),
                                    GrpcSupport.uuidOrNull(execution.getRunId()),
                                    request.getUpdateId(),
                                    request.getUpdateType(),
                                    GrpcSupport.parseJsonBytes(request.getInput()),
                                    GrpcSupport.blankToNull(request.getWaitForStage()),
                                    timeout));
            io.fuseflow.api.v1.UpdateWorkflowExecutionResponse.Builder response =
                    io.fuseflow.api.v1.UpdateWorkflowExecutionResponse.newBuilder()
                            .setUpdateId(result.updateId() == null ? "" : result.updateId())
                            .setStage(result.stage() == null ? "" : result.stage());
            if (result.result() != null) {
                response.setResult(GrpcSupport.jsonBytes(result.result()));
            }
            if (result.failure() != null) {
                response.setFailure(GrpcSupport.jsonBytes(result.failure()));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void respondQueryTaskCompleted(
            io.fuseflow.api.v1.RespondQueryTaskCompletedRequest request,
            StreamObserver<io.fuseflow.api.v1.RespondQueryTaskCompletedResponse>
                    responseObserver) {
        try {
            engine.respondQueryTaskCompleted(
                    request.getQueryId(),
                    GrpcSupport.parseJsonBytes(request.getResult()),
                    GrpcSupport.parseJsonBytes(request.getFailure()));
            responseObserver.onNext(
                    io.fuseflow.api.v1.RespondQueryTaskCompletedResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }
}
