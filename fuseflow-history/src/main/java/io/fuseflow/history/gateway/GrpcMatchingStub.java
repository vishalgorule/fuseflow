package io.fuseflow.history.gateway;

import io.fuseflow.contracts.matching.ActivityTaskRequest;
import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.contracts.matching.QueryTaskRequest;
import io.fuseflow.contracts.matching.WorkflowTaskRequest;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.contracts.rpc.InternalRpc;
import io.fuseflow.contracts.rpc.MatchingCalls;
import io.fuseflow.internal.v1.InternalCallRequest;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.internal.v1.MatchingServiceGrpc;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;

import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Matching boundary implemented as a gRPC client. History sends task enqueue, ack, and poll calls
 * to the matching service instead of using the task store in-process.
 */
public final class GrpcMatchingStub implements MatchingStub, AutoCloseable {

    private final ManagedChannel channel;
    private final MatchingServiceGrpc.MatchingServiceBlockingStub stub;
    private final Duration rpcTimeout;

    public GrpcMatchingStub(ManagedChannel channel, Duration rpcTimeout) {
        this.channel = channel;
        this.stub = MatchingServiceGrpc.newBlockingStub(channel);
        this.rpcTimeout = rpcTimeout == null ? Duration.ofSeconds(30) : rpcTimeout;
    }

    @Override
    public void enqueueWorkflowTask(WorkflowTaskRequest request) {
        execute("enqueueWorkflowTask", new MatchingCalls.EnqueueWorkflow(request), rpcTimeout);
    }

    @Override
    public void enqueueActivityTask(ActivityTaskRequest request) {
        execute("enqueueActivityTask", new MatchingCalls.EnqueueActivity(request), rpcTimeout);
    }

    @Override
    public void enqueueQueryTask(QueryTaskRequest request) {
        execute("enqueueQueryTask", new MatchingCalls.EnqueueQuery(request), rpcTimeout);
    }

    @Override
    public Optional<MatchingTask> pollWorkflowTask(PollWorkflowTaskRequest request) {
        long timeoutMs = request.timeout() == null ? 0 : request.timeout().toMillis();
        MatchingCalls.PollWorkflowTask payload =
                new MatchingCalls.PollWorkflowTask(
                        request.namespaceId(),
                        request.taskQueue(),
                        request.partition(),
                        request.identity(),
                        request.buildId(),
                        request.stickyAttributes(),
                        request.queryOnly(),
                        timeoutMs);
        Duration callTimeout = rpcTimeout.plusMillis(Math.max(0, timeoutMs));
        MatchingTask task = call("pollWorkflowTask", payload, MatchingTask.class, callTimeout);
        return Optional.ofNullable(task);
    }

    @Override
    public Optional<MatchingTask> pollActivityTask(PollActivityTaskRequest request) {
        long timeoutMs = request.timeout() == null ? 0 : request.timeout().toMillis();
        MatchingCalls.PollActivityTask payload =
                new MatchingCalls.PollActivityTask(
                        request.namespaceId(),
                        request.taskQueue(),
                        request.partition(),
                        request.identity(),
                        request.buildId(),
                        timeoutMs);
        Duration callTimeout = rpcTimeout.plusMillis(Math.max(0, timeoutMs));
        MatchingTask task = call("pollActivityTask", payload, MatchingTask.class, callTimeout);
        return Optional.ofNullable(task);
    }

    @Override
    public void ack(MatchingTask task) {
        if (task == null) {
            return;
        }
        MatchingCalls.Ack payload =
                new MatchingCalls.Ack(
                        task.namespaceId(),
                        task.queueName(),
                        task.partitionKey(),
                        task.taskId(),
                        task.kind() == null ? null : task.kind().name());
        execute("ack", payload, rpcTimeout);
    }

    @Override
    public TaskQueueDescription describe(UUID namespaceId, String queueName) {
        return call(
                "describe",
                new MatchingCalls.TaskQueue(namespaceId, queueName),
                TaskQueueDescription.class);
    }

    private <T> T call(String operation, Object payload, Class<T> type) {
        return call(operation, payload, type, rpcTimeout);
    }

    private <T> T call(String operation, Object payload, Class<T> type, Duration timeout) {
        InternalCallResponse response = execute(operation, payload, timeout);
        if (type == null) {
            return null;
        }
        return InternalRpc.decode(response, type);
    }

    private InternalCallResponse execute(
            String operation, Object payload, Duration timeout) {
        InternalCallRequest request = InternalRpc.request(operation, payload);
        try {
            return stub.withDeadlineAfter(Math.max(1, timeout.toMillis()), TimeUnit.MILLISECONDS)
                    .call(request);
        } catch (StatusRuntimeException e) {
            if (InternalRpc.isRetryable(e)) {
                throw new StoreException.Fenced(
                        "Matching call failed: " + e.getStatus().getDescription());
            }
            throw InternalRpc.toRuntime(e);
        }
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
