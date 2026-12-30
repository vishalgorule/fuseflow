package io.fuseflow.internalworker.runtime;

import com.google.protobuf.ByteString;
import io.fuseflow.api.v1.DescribeWorkflowExecutionRequest;
import io.fuseflow.api.v1.DescribeWorkflowExecutionResponse;
import io.fuseflow.api.v1.RequestCancelWorkflowExecutionRequest;
import io.fuseflow.api.v1.StartWorkflowExecutionRequest;
import io.fuseflow.api.v1.StartWorkflowExecutionResponse;
import io.fuseflow.api.v1.TerminateWorkflowExecutionRequest;
import io.fuseflow.api.v1.WorkflowExecution;
import io.fuseflow.api.v1.WorkflowServiceGrpc;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.rpc.InternalApiCalls;
import io.fuseflow.contracts.rpc.InternalRpc;
import io.fuseflow.internal.v1.InternalApiServiceGrpc;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.sdk.replay.JsonSupport;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Blocking gRPC client used by the internal worker to drive workflows and call API-internal
 * schedule metadata operations.
 */
public final class InternalWorkerClient implements AutoCloseable {

    private static final long RPC_DEADLINE_SECONDS = 15;

    private final ManagedChannel channel;
    private final String apiKey;
    private final WorkflowServiceGrpc.WorkflowServiceBlockingStub stub;
    private final InternalApiServiceGrpc.InternalApiServiceBlockingStub internalStub;

    private static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private InternalWorkerClient(ManagedChannel channel, String apiKey) {
        this.channel = channel;
        this.apiKey = apiKey == null ? "" : apiKey.trim();
        WorkflowServiceGrpc.WorkflowServiceBlockingStub workflowStub =
                WorkflowServiceGrpc.newBlockingStub(channel);
        if (apiKey != null && !apiKey.isBlank()) {
            Metadata headers = new Metadata();
            headers.put(AUTHORIZATION, "Bearer " + apiKey.trim());
            workflowStub =
                    workflowStub.withInterceptors(
                            MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        this.stub = workflowStub;
        this.internalStub = InternalApiServiceGrpc.newBlockingStub(channel);
    }

    public static InternalWorkerClient connect(String endpoint) {
        return connect(endpoint, "");
    }

    public static InternalWorkerClient connect(String endpoint, String apiKey) {
        ManagedChannel channel = NettyChannelBuilder.forTarget(endpoint).usePlaintext().build();
        return new InternalWorkerClient(channel, apiKey);
    }

    public static InternalWorkerClient inProcess(String serverName) {
        ManagedChannel channel =
                InProcessChannelBuilder.forName(serverName).directExecutor().build();
        return new InternalWorkerClient(channel, "");
    }

    public ManagedChannel channel() {
        return channel;
    }

    public String apiKey() {
        return apiKey;
    }

    public StartWorkflowExecutionResponse startWorkflow(
            String namespace,
            String workflowId,
            String workflowType,
            String taskQueue,
            Object input,
            String requestId,
            String identity,
            String reusePolicy,
            String conflictPolicy,
            long workflowExecutionTimeoutMs,
            long workflowRunTimeoutMs,
            long workflowTaskTimeoutMs)
            throws StatusRuntimeException {
        StartWorkflowExecutionRequest.Builder request =
                StartWorkflowExecutionRequest.newBuilder()
                        .setNamespace(nullToEmpty(namespace))
                        .setWorkflowId(nullToEmpty(workflowId))
                        .setWorkflowType(nullToEmpty(workflowType))
                        .setTaskQueue(nullToEmpty(taskQueue))
                        .setRequestId(nullToEmpty(requestId))
                        .setIdentity(nullToEmpty(identity))
                        .setWorkflowIdReusePolicy(nullToEmpty(reusePolicy))
                        .setWorkflowIdConflictPolicy(nullToEmpty(conflictPolicy))
                        .setWorkflowExecutionTimeoutMs(workflowExecutionTimeoutMs)
                        .setWorkflowRunTimeoutMs(workflowRunTimeoutMs)
                        .setWorkflowTaskTimeoutMs(workflowTaskTimeoutMs);
        if (input != null) {
            request.setInput(ByteString.copyFromUtf8(JsonSupport.writeJson(input)));
        }
        return stub.withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .startWorkflowExecution(request.build());
    }

    public DescribeWorkflowExecutionResponse describeWorkflow(
            String namespace, String workflowId, String runId) throws StatusRuntimeException {
        WorkflowExecution.Builder execution =
                WorkflowExecution.newBuilder().setWorkflowId(nullToEmpty(workflowId));
        if (runId != null && !runId.isBlank()) {
            execution.setRunId(runId);
        }
        return stub.withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .describeWorkflowExecution(
                        DescribeWorkflowExecutionRequest.newBuilder()
                                .setNamespace(nullToEmpty(namespace))
                                .setExecution(execution)
                                .build());
    }

    public void requestCancel(
            String namespace, String workflowId, String runId, String cause, String identity) {
        RequestCancelWorkflowExecutionRequest.Builder request =
                RequestCancelWorkflowExecutionRequest.newBuilder()
                        .setNamespace(nullToEmpty(namespace))
                        .setWorkflowId(nullToEmpty(workflowId))
                        .setCause(nullToEmpty(cause))
                        .setIdentity(nullToEmpty(identity));
        if (runId != null && !runId.isBlank()) {
            request.setRunId(runId);
        }
        stub.withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .requestCancelWorkflowExecution(request.build());
    }

    public void terminate(
            String namespace, String workflowId, String runId, String reason, String identity) {
        TerminateWorkflowExecutionRequest.Builder request =
                TerminateWorkflowExecutionRequest.newBuilder()
                        .setNamespace(nullToEmpty(namespace))
                        .setWorkflowId(nullToEmpty(workflowId))
                        .setReason(nullToEmpty(reason))
                        .setIdentity(nullToEmpty(identity));
        if (runId != null && !runId.isBlank()) {
            request.setRunId(runId);
        }
        stub.withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .terminateWorkflowExecution(request.build());
    }

    public InternalApiCalls.NamespaceResult ensureSystemNamespace() {
        InternalCallResponse response =
                call("ensureSystemNamespace", null);
        return InternalRpc.decode(response, InternalApiCalls.NamespaceResult.class);
    }

    public boolean scheduleExists(UUID namespaceId, String scheduleId) {
        InternalCallResponse response =
                call(
                        "scheduleExists",
                        new InternalApiCalls.ScheduleRef(namespaceId, scheduleId));
        InternalApiCalls.Exists exists =
                InternalRpc.decode(response, InternalApiCalls.Exists.class);
        return exists != null && exists.exists();
    }

    public Map<String, Object> getScheduleRun(
            UUID namespaceId, String scheduleId, String fireKey) {
        InternalCallResponse response =
                call(
                        "getScheduleRun",
                        new InternalApiCalls.ScheduleRunRef(namespaceId, scheduleId, fireKey));
        InternalApiCalls.ScheduleRunPayload payload =
                InternalRpc.decode(response, InternalApiCalls.ScheduleRunPayload.class);
        return payload == null || payload.run() == null ? null : Json.toMap(payload.run());
    }

    public void addScheduleRun(Map<String, Object> run) {
        call("addScheduleRun", new InternalApiCalls.ScheduleRunPayload(run));
    }

    public long syncScheduleState(
            UUID namespaceId,
            String scheduleId,
            boolean paused,
            Instant lastFireTime,
            Instant nextFireTime) {
        InternalCallResponse response =
                call(
                        "syncScheduleState",
                        new InternalApiCalls.ScheduleStateSync(
                                namespaceId,
                                scheduleId,
                                paused,
                                lastFireTime,
                                nextFireTime,
                                System.currentTimeMillis()));
        InternalApiCalls.ScheduleStateResult result =
                InternalRpc.decode(response, InternalApiCalls.ScheduleStateResult.class);
        return result == null ? System.currentTimeMillis() : result.nowEpochMs();
    }

    private InternalCallResponse call(String operation, Object payload) {
        try {
            return internalStub
                    .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                    .call(InternalRpc.request(operation, payload));
        } catch (StatusRuntimeException e) {
            if (isTransient(e) || isNotFound(e)) {
                throw new StatusRuntimeException(
                        Status.UNAVAILABLE.withDescription(e.getStatus().getDescription()));
            }
            throw e;
        }
    }

    public static boolean isNotFound(StatusRuntimeException e) {
        return e.getStatus().getCode() == Status.Code.NOT_FOUND;
    }

    public static boolean isTransient(StatusRuntimeException e) {
        Status.Code code = e.getStatus().getCode();
        return code == Status.Code.UNAVAILABLE
                || code == Status.Code.DEADLINE_EXCEEDED
                || code == Status.Code.RESOURCE_EXHAUSTED;
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
