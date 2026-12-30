package io.fuseflow.matching.grpc;

import com.google.protobuf.ByteString;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.rpc.InternalRpc;
import io.fuseflow.contracts.rpc.MatchingCalls;
import io.fuseflow.internal.v1.InternalCallRequest;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.internal.v1.MatchingServiceGrpc;
import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Internal matching gRPC endpoint. History and API call queue operations here; internal worker
 * calls rebalance and queue admin operations.
 */
@Service
public class MatchingGrpcService extends MatchingServiceGrpc.MatchingServiceImplBase {

    private final MatchingEngine engine;
    private final MatchingPeerClient peers = new MatchingPeerClient();

    public MatchingGrpcService(MatchingEngine engine) {
        this.engine = engine;
    }

    @PreDestroy
    void close() {
        peers.close();
    }

    @Override
    public void call(
            InternalCallRequest request, StreamObserver<InternalCallResponse> responseObserver) {
        try {
            if (!Boolean.TRUE.equals(ForwardedServerInterceptor.FORWARDED.get())) {
                String target = peerTarget(request);
                if (target != null) {
                    try {
                        InternalCallResponse forwarded = peers.forward(target, request);
                        responseObserver.onNext(forwarded);
                        responseObserver.onCompleted();
                        return;
                    } catch (StatusRuntimeException e) {
                        responseObserver.onError(e);
                        return;
                    }
                }
            }
            Object result = dispatch(request);
            InternalCallResponse.Builder response = InternalCallResponse.newBuilder();
            if (result != null) {
                response.setPayload(ByteString.copyFromUtf8(Json.write(result)));
                response.setPresent(true);
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(toStatus(e));
        }
    }

    private String peerTarget(InternalCallRequest request) {
        String operation = request.getOperation();
        String json = request.getPayload().toStringUtf8();
        UUID namespaceId;
        String queueName;
        try {
            switch (operation) {
                case "enqueueWorkflowTask" -> {
                    var call = Json.read(json, MatchingCalls.EnqueueWorkflow.class);
                    namespaceId = call.request().namespaceId();
                    queueName = call.request().queueName();
                }
                case "enqueueActivityTask" -> {
                    var call = Json.read(json, MatchingCalls.EnqueueActivity.class);
                    namespaceId = call.request().namespaceId();
                    queueName = call.request().queueName();
                }
                case "enqueueQueryTask" -> {
                    var call = Json.read(json, MatchingCalls.EnqueueQuery.class);
                    namespaceId = call.request().namespaceId();
                    queueName = call.request().queueName();
                }
                case "pollWorkflowTask" -> {
                    var call = Json.read(json, MatchingCalls.PollWorkflowTask.class);
                    namespaceId = call.namespaceId();
                    queueName = call.taskQueue();
                }
                case "pollActivityTask" -> {
                    var call = Json.read(json, MatchingCalls.PollActivityTask.class);
                    namespaceId = call.namespaceId();
                    queueName = call.taskQueue();
                }
                case "ack" -> {
                    var call = Json.read(json, MatchingCalls.Ack.class);
                    namespaceId = call.namespaceId();
                    queueName = call.queueName();
                }
                default -> {
                    return null;
                }
            }
        } catch (RuntimeException e) {
            return null;
        }
        return engine.remoteQueueOwnerAddress(namespaceId, queueName).orElse(null);
    }

    private Object dispatch(InternalCallRequest request) {
        String operation = request.getOperation();
        String json = request.getPayload().toStringUtf8();
        return switch (operation) {
            case "enqueueWorkflowTask" -> {
                MatchingCalls.EnqueueWorkflow call =
                        Json.read(json, MatchingCalls.EnqueueWorkflow.class);
                engine.enqueueWorkflowTask(call.request());
                yield null;
            }
            case "enqueueActivityTask" -> {
                MatchingCalls.EnqueueActivity call =
                        Json.read(json, MatchingCalls.EnqueueActivity.class);
                engine.enqueueActivityTask(call.request());
                yield null;
            }
            case "enqueueQueryTask" -> {
                MatchingCalls.EnqueueQuery call =
                        Json.read(json, MatchingCalls.EnqueueQuery.class);
                engine.enqueueQueryTask(call.request());
                yield null;
            }
            case "pollWorkflowTask" -> {
                MatchingCalls.PollWorkflowTask call =
                        Json.read(json, MatchingCalls.PollWorkflowTask.class);
                Optional<MatchingTask> task =
                        engine.pollWorkflowTask(
                                new PollWorkflowTaskRequest(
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
            case "pollActivityTask" -> {
                MatchingCalls.PollActivityTask call =
                        Json.read(json, MatchingCalls.PollActivityTask.class);
                Optional<MatchingTask> task =
                        engine.pollActivityTask(
                                new PollActivityTaskRequest(
                                        call.namespaceId(),
                                        call.taskQueue(),
                                        call.partition(),
                                        call.identity(),
                                        call.buildId(),
                                        Duration.ofMillis(call.timeoutMs())));
                yield task.orElse(null);
            }
            case "ack" -> {
                MatchingCalls.Ack call = Json.read(json, MatchingCalls.Ack.class);
                engine.ack(toTask(call));
                yield null;
            }
            case "describe" -> {
                MatchingCalls.TaskQueue call = Json.read(json, MatchingCalls.TaskQueue.class);
                yield engine.describe(call.namespaceId(), call.queueName());
            }
            case "listTaskQueues" -> {
                MatchingCalls.TaskQueue call = Json.read(json, MatchingCalls.TaskQueue.class);
                List<Object> queues = new ArrayList<>(engine.listTaskQueues(call.namespaceId()));
                yield new MatchingCalls.TaskQueueList(queues);
            }
            case "getTaskQueue" -> {
                MatchingCalls.TaskQueue call = Json.read(json, MatchingCalls.TaskQueue.class);
                yield engine.getTaskQueue(call.namespaceId(), call.queueName());
            }
            case "updateRateLimit" -> {
                MatchingCalls.UpdateRateLimit call =
                        Json.read(json, MatchingCalls.UpdateRateLimit.class);
                yield engine.updateRateLimit(
                        call.namespaceId(), call.queueName(), call.rateLimitOpsPerSec());
            }
            case "updateVersioningRules" -> {
                MatchingCalls.UpdateVersioningRules call =
                        Json.read(json, MatchingCalls.UpdateVersioningRules.class);
                yield engine.updateVersioningRules(
                        call.namespaceId(), call.queueName(), call.body());
            }
            case "deleteNamespaceData" -> {
                UUID namespaceId = Json.read(json, UUID.class);
                engine.deleteNamespaceData(namespaceId);
                yield null;
            }
            case "rebalance" -> {
                MatchingCalls.Rebalance call = Json.read(json, MatchingCalls.Rebalance.class);
                yield new MatchingCalls.RebalanceResult(engine.rebalancePartitions(call.input()));
            }
            default ->
                    throw new HistoryException(
                            Code.UNIMPLEMENTED, "Unknown matching operation: " + operation);
        };
    }

    private static MatchingTask toTask(MatchingCalls.Ack call) {
        MatchingTaskKind kind =
                call.kind() == null ? MatchingTaskKind.WORKFLOW : MatchingTaskKind.valueOf(call.kind());
        return MatchingTask.builder()
                .namespaceId(call.namespaceId())
                .queueName(call.queueName())
                .partitionKey(call.partitionKey())
                .taskId(call.taskId())
                .kind(kind)
                .payloadJson("{}")
                .build();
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
                    .withDescription("Partition ownership changed")
                    .withCause(e)
                    .asRuntimeException();
        }
        return Status.INTERNAL.withDescription("Internal server error").withCause(e).asRuntimeException();
    }
}
