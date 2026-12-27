package io.fuseflow.api.client;

import io.fuseflow.api.metrics.TracePropagationInterceptor;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.contracts.rpc.InternalRpc;
import io.fuseflow.contracts.rpc.MatchingCalls;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.internal.v1.MatchingServiceGrpc;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * gRPC implementation of {@link MatchingClient}.
 */
public final class GrpcMatchingClient implements MatchingClient, AutoCloseable {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(20);

    private final ManagedChannel channel;
    private final MatchingServiceGrpc.MatchingServiceBlockingStub stub;
    private final Duration rpcTimeout;

    public GrpcMatchingClient(ManagedChannel channel, Duration rpcTimeout) {
        this.channel = channel;
        this.stub =
                MatchingServiceGrpc.newBlockingStub(channel)
                        .withInterceptors(new TracePropagationInterceptor());
        this.rpcTimeout = rpcTimeout == null ? DEFAULT_TIMEOUT : rpcTimeout;
    }

    @Override
    public List<TaskQueueMetadata> listTaskQueues(UUID namespaceId) {
        MatchingCalls.TaskQueueList result =
                call(
                        "listTaskQueues",
                        new MatchingCalls.TaskQueue(namespaceId, null),
                        MatchingCalls.TaskQueueList.class);
        List<TaskQueueMetadata> queues = new ArrayList<>();
        if (result != null && result.taskQueues() != null) {
            for (Object item : result.taskQueues()) {
                queues.add(Json.convert(item, TaskQueueMetadata.class));
            }
        }
        return queues;
    }

    @Override
    public TaskQueueMetadata getTaskQueue(UUID namespaceId, String queueName) {
        return call(
                "getTaskQueue",
                new MatchingCalls.TaskQueue(namespaceId, queueName),
                TaskQueueMetadata.class);
    }

    @Override
    public TaskQueueDescription describe(UUID namespaceId, String queueName) {
        return call(
                "describe",
                new MatchingCalls.TaskQueue(namespaceId, queueName),
                TaskQueueDescription.class);
    }

    @Override
    public TaskQueueMetadata updateRateLimit(
            UUID namespaceId, String queueName, Integer rateLimitOpsPerSec) {
        return call(
                "updateRateLimit",
                new MatchingCalls.UpdateRateLimit(namespaceId, queueName, rateLimitOpsPerSec),
                TaskQueueMetadata.class);
    }

    @Override
    public TaskQueueMetadata updateVersioningRules(
            UUID namespaceId, String queueName, Map<String, Object> body) {
        return call(
                "updateVersioningRules",
                new MatchingCalls.UpdateVersioningRules(namespaceId, queueName, body),
                TaskQueueMetadata.class);
    }

    @Override
    public void deleteNamespaceData(UUID namespaceId) {
        call("deleteNamespaceData", namespaceId, null, Duration.ofMinutes(2));
    }

    private <T> T call(String operation, Object payload, Class<T> type) {
        return call(operation, payload, type, rpcTimeout);
    }

    private <T> T call(String operation, Object payload, Class<T> type, Duration timeout) {
        InternalCallResponse response;
        try {
            response =
                    stub.withDeadlineAfter(
                                    Math.max(1, timeout.toMillis()), TimeUnit.MILLISECONDS)
                            .call(InternalRpc.request(operation, payload));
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
