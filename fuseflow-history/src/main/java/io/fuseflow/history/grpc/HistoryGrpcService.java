package io.fuseflow.history.grpc;

import com.google.protobuf.ByteString;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.SignalWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.rpc.HistoryCalls;
import io.fuseflow.contracts.rpc.InternalRpc;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.engine.PollForwardException;
import io.fuseflow.internal.v1.HistoryServiceGrpc;
import io.fuseflow.internal.v1.InternalCallRequest;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.persistence.spi.StoreException;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Internal history gRPC endpoint. API nodes call workflow operations here; internal worker calls
 * the rebalance admin operation.
 */
@Service
public class HistoryGrpcService extends HistoryServiceGrpc.HistoryServiceImplBase {

    private final HistoryEngine engine;
    private final HistoryPeerClient peers = new HistoryPeerClient();

    public HistoryGrpcService(HistoryEngine engine) {
        this.engine = engine;
    }

    @PreDestroy
    void close() {
        peers.close();
    }

    @Override
    public void call(
            InternalCallRequest request, StreamObserver<InternalCallResponse> responseObserver) {
        boolean forwarded = Boolean.TRUE.equals(ForwardedServerInterceptor.FORWARDED.get());
        try {
            if (!forwarded) {
                Integer shardId = shardForForward(request);
                if (shardId != null) {
                    String target = engine.remoteShardOwnerAddress(shardId).orElse(null);
                    if (target != null) {
                        try {
                            InternalCallResponse response = peers.forward(target, request);
                            responseObserver.onNext(response);
                            responseObserver.onCompleted();
                            return;
                        } catch (StatusRuntimeException e) {
                            responseObserver.onError(e);
                            return;
                        }
                    }
                }
            }
            send(responseObserver, dispatch(request));
        } catch (PollForwardException e) {
            if (!forwarded) {
                String target = engine.remoteShardOwnerAddress(e.shardId()).orElse(null);
                if (target != null) {
                    InternalCallRequest forwardedRequest;
                    if (e.workflowRequest() != null) {
                        forwardedRequest =
                                InternalRpc.request(
                                        "acceptPolledWorkflowTask",
                                        new HistoryCalls.AcceptPolledWorkflowTask(
                                                e.task(), e.workflowRequest()));
                    } else {
                        forwardedRequest =
                                InternalRpc.request(
                                        "acceptPolledActivityTask",
                                        new HistoryCalls.AcceptPolledActivityTask(
                                                e.task(), e.activityRequest()));
                    }
                    try {
                        InternalCallResponse response = peers.forward(target, forwardedRequest);
                        responseObserver.onNext(response);
                        responseObserver.onCompleted();
                        return;
                    } catch (StatusRuntimeException ex) {
                        responseObserver.onError(ex);
                        return;
                    }
                }
            }
            responseObserver.onError(
                    toStatus(
                            new HistoryException(
                                    Code.UNAVAILABLE, "Shard owner unavailable")));
        } catch (RuntimeException e) {
            if (!forwarded
                    && "respondQueryTaskCompleted".equals(request.getOperation())
                    && e instanceof HistoryException historyException
                    && historyException.code() == Code.NOT_FOUND) {
                for (String peer : engine.liveHistoryPeerAddresses()) {
                    try {
                        InternalCallResponse response = peers.forward(peer, request);
                        responseObserver.onNext(response);
                        responseObserver.onCompleted();
                        return;
                    } catch (StatusRuntimeException ignored) {
                        // This peer does not hold the pending query.
                    }
                }
            }
            responseObserver.onError(toStatus(e));
        }
    }

    private static void send(
            StreamObserver<InternalCallResponse> responseObserver, Object result) {
        InternalCallResponse.Builder response = InternalCallResponse.newBuilder();
        if (result != null) {
            response.setPayload(ByteString.copyFromUtf8(Json.write(result)));
            response.setPresent(true);
        }
        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    private Integer shardForForward(InternalCallRequest request) {
        String operation = request.getOperation();
        String json = request.getPayload().toStringUtf8();
        try {
            return switch (operation) {
                case "startWorkflow" -> {
                    StartWorkflowRequest call = Json.read(json, StartWorkflowRequest.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "signalWithStart" -> {
                    HistoryCalls.SignalWithStart call =
                            Json.read(json, HistoryCalls.SignalWithStart.class);
                    yield engine.shardIdFor(
                            call.start().namespaceId(), call.start().workflowId());
                }
                case "describeWorkflow" -> {
                    HistoryCalls.DescribeWorkflow call =
                            Json.read(json, HistoryCalls.DescribeWorkflow.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "getHistory" -> {
                    HistoryCalls.GetHistory call = Json.read(json, HistoryCalls.GetHistory.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "deleteWorkflow" -> {
                    HistoryCalls.DeleteWorkflow call =
                            Json.read(json, HistoryCalls.DeleteWorkflow.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "signalWorkflow" -> {
                    SignalWorkflowRequest call =
                            Json.read(json, SignalWorkflowRequest.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "requestCancelWorkflow" -> {
                    HistoryCalls.RequestCancel call =
                            Json.read(json, HistoryCalls.RequestCancel.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "queryWorkflow" -> {
                    HistoryCalls.QueryWorkflow call =
                            Json.read(json, HistoryCalls.QueryWorkflow.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "updateWorkflow" -> {
                    HistoryCalls.UpdateWorkflow call =
                            Json.read(json, HistoryCalls.UpdateWorkflow.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "terminateWorkflow" -> {
                    HistoryCalls.TerminateWorkflow call =
                            Json.read(json, HistoryCalls.TerminateWorkflow.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "purgeRun" -> {
                    HistoryCalls.PurgeRun call = Json.read(json, HistoryCalls.PurgeRun.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "respondActivityTaskCompletedById" -> {
                    HistoryCalls.RespondActivityTaskCompletedById call =
                            Json.read(json, HistoryCalls.RespondActivityTaskCompletedById.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "respondActivityTaskFailedById" -> {
                    HistoryCalls.RespondActivityTaskFailedById call =
                            Json.read(json, HistoryCalls.RespondActivityTaskFailedById.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "respondActivityTaskCanceledById" -> {
                    HistoryCalls.RespondActivityTaskCanceledById call =
                            Json.read(json, HistoryCalls.RespondActivityTaskCanceledById.class);
                    yield engine.shardIdFor(call.namespaceId(), call.workflowId());
                }
                case "getWorkflowTaskHistory" -> {
                    HistoryCalls.GetWorkflowTaskHistory call =
                            Json.read(json, HistoryCalls.GetWorkflowTaskHistory.class);
                    yield engine.shardForTaskToken(call.taskToken());
                }
                case "respondWorkflowTaskCompleted" -> {
                    HistoryCalls.RespondWorkflowTaskCompleted call =
                            Json.read(json, HistoryCalls.RespondWorkflowTaskCompleted.class);
                    yield engine.shardForTaskToken(call.taskToken());
                }
                case "respondWorkflowTaskFailed" -> {
                    HistoryCalls.RespondWorkflowTaskFailed call =
                            Json.read(json, HistoryCalls.RespondWorkflowTaskFailed.class);
                    yield engine.shardForTaskToken(call.taskToken());
                }
                case "respondActivityTaskCompleted" -> {
                    HistoryCalls.RespondActivityTaskCompleted call =
                            Json.read(json, HistoryCalls.RespondActivityTaskCompleted.class);
                    yield engine.shardForTaskToken(call.taskToken());
                }
                case "respondActivityTaskFailed" -> {
                    HistoryCalls.RespondActivityTaskFailed call =
                            Json.read(json, HistoryCalls.RespondActivityTaskFailed.class);
                    yield engine.shardForTaskToken(call.taskToken());
                }
                case "respondActivityTaskCanceled" -> {
                    HistoryCalls.RespondActivityTaskCanceled call =
                            Json.read(json, HistoryCalls.RespondActivityTaskCanceled.class);
                    yield engine.shardForTaskToken(call.taskToken());
                }
                case "recordActivityTaskHeartbeat" -> {
                    HistoryCalls.RecordActivityTaskHeartbeat call =
                            Json.read(json, HistoryCalls.RecordActivityTaskHeartbeat.class);
                    yield engine.shardForTaskToken(call.taskToken());
                }
                default -> null;
            };
        } catch (RuntimeException e) {
            return null;
        }
    }

    private Object dispatch(InternalCallRequest request) {
        String operation = request.getOperation();
        String json = request.getPayload().toStringUtf8();
        return switch (operation) {
            case "startWorkflow" ->
                    engine.startWorkflow(Json.read(json, StartWorkflowRequest.class));
            case "describeWorkflow" -> {
                HistoryCalls.DescribeWorkflow call =
                        Json.read(json, HistoryCalls.DescribeWorkflow.class);
                yield engine.describeWorkflow(
                        call.namespaceId(), call.workflowId(), call.runId());
            }
            case "getHistory" -> {
                HistoryCalls.GetHistory call = Json.read(json, HistoryCalls.GetHistory.class);
                yield engine.getHistory(
                        call.namespaceId(),
                        call.workflowId(),
                        call.runId(),
                        call.fromEventId(),
                        call.maxBytes(),
                        call.waitForNewEvent());
            }
            case "deleteWorkflow" -> {
                HistoryCalls.DeleteWorkflow call =
                        Json.read(json, HistoryCalls.DeleteWorkflow.class);
                engine.deleteWorkflowExecution(
                        call.namespaceId(), call.workflowId(), call.runId());
                yield null;
            }
            case "getWorkflowTaskHistory" -> {
                HistoryCalls.GetWorkflowTaskHistory call =
                        Json.read(json, HistoryCalls.GetWorkflowTaskHistory.class);
                yield engine.getWorkflowTaskHistory(call.taskToken(), call.nextPageToken());
            }
            case "signalWorkflow" -> {
                engine.signalWorkflow(Json.read(json, SignalWorkflowRequest.class));
                yield null;
            }
            case "signalWithStart" -> {
                HistoryCalls.SignalWithStart call =
                        Json.read(json, HistoryCalls.SignalWithStart.class);
                yield engine.signalWithStart(call.start(), call.signalName(), call.signalInput());
            }
            case "requestCancelWorkflow" -> {
                HistoryCalls.RequestCancel call =
                        Json.read(json, HistoryCalls.RequestCancel.class);
                engine.requestCancelWorkflow(
                        call.namespaceId(),
                        call.workflowId(),
                        call.runId(),
                        call.cause(),
                        call.identity());
                yield null;
            }
            case "queryWorkflow" -> {
                HistoryCalls.QueryWorkflow call =
                        Json.read(json, HistoryCalls.QueryWorkflow.class);
                yield engine.queryWorkflow(
                        call.namespaceId(),
                        call.workflowId(),
                        call.runId(),
                        call.queryType(),
                        call.queryArgs(),
                        call.consistency(),
                        call.queryRejectCondition(),
                        Duration.ofMillis(call.timeoutMs()));
            }
            case "respondQueryTaskCompleted" -> {
                HistoryCalls.RespondQueryTaskCompleted call =
                        Json.read(json, HistoryCalls.RespondQueryTaskCompleted.class);
                engine.respondQueryTaskCompleted(call.queryId(), call.result(), call.failure());
                yield null;
            }
            case "updateWorkflow" -> {
                HistoryCalls.UpdateWorkflow call =
                        Json.read(json, HistoryCalls.UpdateWorkflow.class);
                yield engine.updateWorkflow(
                        new io.fuseflow.contracts.model.UpdateWorkflowRequest(
                                call.namespaceId(),
                                call.workflowId(),
                                call.runId(),
                                call.updateId(),
                                call.updateName(),
                                call.input(),
                                call.waitForStage(),
                                Duration.ofMillis(call.timeoutMs())));
            }
            case "terminateWorkflow" -> {
                HistoryCalls.TerminateWorkflow call =
                        Json.read(json, HistoryCalls.TerminateWorkflow.class);
                engine.terminateWorkflow(
                        call.namespaceId(),
                        call.workflowId(),
                        call.runId(),
                        call.reason(),
                        call.details(),
                        call.identity());
                yield null;
            }
            case "pollWorkflowTask" -> {
                HistoryCalls.PollWorkflowTask call =
                        Json.read(json, HistoryCalls.PollWorkflowTask.class);
                Optional<PolledWorkflowTask> task =
                        engine.pollWorkflowTask(
                                new io.fuseflow.contracts.model.PollWorkflowTaskRequest(
                                        call.namespaceId(),
                                        call.taskQueue(),
                                        call.partition(),
                                        call.identity(),
                                        call.buildId(),
                                        call.stickyAttributes(),
                                        call.queryOnly(),
                                        Duration.ofMillis(call.timeoutMs())));
                yield task.orElse(null);
            }
            case "respondWorkflowTaskCompleted" -> {
                HistoryCalls.RespondWorkflowTaskCompleted call =
                        Json.read(json, HistoryCalls.RespondWorkflowTaskCompleted.class);
                List<WorkflowCommand> commands =
                        call.commands() == null ? List.of() : new ArrayList<>(call.commands());
                engine.respondWorkflowTaskCompleted(
                        call.taskToken(), commands, call.identity(), call.sticky());
                yield null;
            }
            case "respondWorkflowTaskFailed" -> {
                HistoryCalls.RespondWorkflowTaskFailed call =
                        Json.read(json, HistoryCalls.RespondWorkflowTaskFailed.class);
                engine.respondWorkflowTaskFailed(
                        call.taskToken(), call.cause(), call.failure(), call.identity());
                yield null;
            }
            case "pollActivityTask" -> {
                HistoryCalls.PollActivityTask call =
                        Json.read(json, HistoryCalls.PollActivityTask.class);
                Optional<PolledActivityTask> task =
                        engine.pollActivityTask(
                                new io.fuseflow.contracts.model.PollActivityTaskRequest(
                                        call.namespaceId(),
                                        call.taskQueue(),
                                        call.partition(),
                                        call.identity(),
                                        call.buildId(),
                                        Duration.ofMillis(call.timeoutMs())));
                yield task.orElse(null);
            }
            case "respondActivityTaskCompleted" -> {
                HistoryCalls.RespondActivityTaskCompleted call =
                        Json.read(json, HistoryCalls.RespondActivityTaskCompleted.class);
                engine.respondActivityTaskCompleted(call.taskToken(), call.result());
                yield null;
            }
            case "respondActivityTaskFailed" -> {
                HistoryCalls.RespondActivityTaskFailed call =
                        Json.read(json, HistoryCalls.RespondActivityTaskFailed.class);
                engine.respondActivityTaskFailed(
                        call.taskToken(), call.failure(), call.identity());
                yield null;
            }
            case "respondActivityTaskCanceled" -> {
                HistoryCalls.RespondActivityTaskCanceled call =
                        Json.read(json, HistoryCalls.RespondActivityTaskCanceled.class);
                engine.respondActivityTaskCanceled(
                        call.taskToken(), call.details(), call.identity());
                yield null;
            }
            case "recordActivityTaskHeartbeat" -> {
                HistoryCalls.RecordActivityTaskHeartbeat call =
                        Json.read(json, HistoryCalls.RecordActivityTaskHeartbeat.class);
                yield engine.recordActivityTaskHeartbeat(call.taskToken(), call.details());
            }
            case "respondActivityTaskCompletedById" -> {
                HistoryCalls.RespondActivityTaskCompletedById call =
                        Json.read(json, HistoryCalls.RespondActivityTaskCompletedById.class);
                engine.respondActivityTaskCompletedById(
                        call.namespaceId(),
                        call.workflowId(),
                        call.runId(),
                        call.activityId(),
                        call.result());
                yield null;
            }
            case "respondActivityTaskFailedById" -> {
                HistoryCalls.RespondActivityTaskFailedById call =
                        Json.read(json, HistoryCalls.RespondActivityTaskFailedById.class);
                engine.respondActivityTaskFailedById(
                        call.namespaceId(),
                        call.workflowId(),
                        call.runId(),
                        call.activityId(),
                        call.failure(),
                        call.identity());
                yield null;
            }
            case "respondActivityTaskCanceledById" -> {
                HistoryCalls.RespondActivityTaskCanceledById call =
                        Json.read(json, HistoryCalls.RespondActivityTaskCanceledById.class);
                engine.respondActivityTaskCanceledById(
                        call.namespaceId(),
                        call.workflowId(),
                        call.runId(),
                        call.activityId(),
                        call.details(),
                        call.identity());
                yield null;
            }
            case "acceptPolledWorkflowTask" -> {
                HistoryCalls.AcceptPolledWorkflowTask call =
                        Json.read(json, HistoryCalls.AcceptPolledWorkflowTask.class);
                yield engine.acceptPolledWorkflowTask(call.task(), call.request()).orElse(null);
            }
            case "acceptPolledActivityTask" -> {
                HistoryCalls.AcceptPolledActivityTask call =
                        Json.read(json, HistoryCalls.AcceptPolledActivityTask.class);
                yield engine.acceptPolledActivityTask(call.task(), call.request()).orElse(null);
            }
            case "purgeRun" -> {
                HistoryCalls.PurgeRun call = Json.read(json, HistoryCalls.PurgeRun.class);
                boolean purged =
                        engine.purgeRun(
                                call.namespaceId(),
                                call.workflowId(),
                                call.runId(),
                                call.allowOpen());
                yield new HistoryCalls.PurgeResult(purged);
            }
            case "rebalance" -> {
                HistoryCalls.Rebalance call = Json.read(json, HistoryCalls.Rebalance.class);
                yield new HistoryCalls.RebalanceResult(engine.rebalanceShards(call.input()));
            }
            case "countOpenExecutions" -> {
                HistoryCalls.NamespaceRef call = Json.read(json, HistoryCalls.NamespaceRef.class);
                yield new HistoryCalls.CountResult(engine.countOpenExecutions(call.namespaceId()));
            }
            case "cleanupNamespace" -> {
                HistoryCalls.NamespaceRef call = Json.read(json, HistoryCalls.NamespaceRef.class);
                engine.cleanupNamespace(call.namespaceId(), call.namespaceName());
                yield null;
            }
            case "listWorkflows" -> {
                HistoryCalls.VisibilityQueryCall call =
                        Json.read(json, HistoryCalls.VisibilityQueryCall.class);
                yield engine.listWorkflows(
                        call.namespaceId(),
                        call.query(),
                        call.orderBy(),
                        call.nextPageToken(),
                        call.pageSize());
            }
            case "countWorkflows" -> {
                HistoryCalls.VisibilityQueryCall call =
                        Json.read(json, HistoryCalls.VisibilityQueryCall.class);
                yield new HistoryCalls.CountResult(
                        engine.countWorkflows(call.namespaceId(), call.query()));
            }
            case "isSearchAttributeInUse" -> {
                HistoryCalls.NameRef call = Json.read(json, HistoryCalls.NameRef.class);
                yield engine.isSearchAttributeInUse(call.name());
            }
            default ->
                    throw new HistoryException(
                            Code.UNIMPLEMENTED, "Unknown history operation: " + operation);
        };
    }

    private static StatusRuntimeException toStatus(RuntimeException e) {
        if (e instanceof HistoryException) {
            return InternalRpc.toStatus(e);
        }
        if (e instanceof StoreException.InvalidArgument) {
            return Status.INVALID_ARGUMENT.withDescription(e.getMessage()).withCause(e).asRuntimeException();
        }
        if (e instanceof StoreException.NotFound) {
            return Status.NOT_FOUND.withDescription(e.getMessage()).withCause(e).asRuntimeException();
        }
        if (e instanceof StoreException.AlreadyExists) {
            return Status.ALREADY_EXISTS.withDescription(e.getMessage()).withCause(e).asRuntimeException();
        }
        if (e instanceof StoreException.Conflict) {
            return Status.FAILED_PRECONDITION
                    .withDescription(e.getMessage())
                    .withCause(e)
                    .asRuntimeException();
        }
        if (e instanceof StoreException.ResourceExhausted) {
            return Status.RESOURCE_EXHAUSTED
                    .withDescription(e.getMessage())
                    .withCause(e)
                    .asRuntimeException();
        }
        if (e instanceof StoreException.Fenced) {
            return Status.UNAVAILABLE
                    .withDescription("Shard ownership changed")
                    .withCause(e)
                    .asRuntimeException();
        }
        return Status.INTERNAL.withDescription("Internal server error").withCause(e).asRuntimeException();
    }
}
