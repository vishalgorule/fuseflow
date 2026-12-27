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
import io.fuseflow.sdk.replay.JsonSupport;

import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.inprocess.InProcessChannelBuilder;

import java.util.concurrent.TimeUnit;

/**
 * Blocking gRPC client used by the internal worker to drive workflows.
 */
public final class InternalWorkerClient implements AutoCloseable {

    private static final long RPC_DEADLINE_SECONDS = 15;

    private final ManagedChannel channel;
    private final WorkflowServiceGrpc.WorkflowServiceBlockingStub stub;

    private InternalWorkerClient(ManagedChannel channel) {
        this.channel = channel;
        this.stub = WorkflowServiceGrpc.newBlockingStub(channel);
    }

    public static InternalWorkerClient connect(String endpoint) {
        ManagedChannel channel =
                NettyChannelBuilder.forTarget(endpoint).usePlaintext().build();
        return new InternalWorkerClient(channel);
    }

    public static InternalWorkerClient inProcess(String serverName) {
        ManagedChannel channel =
                InProcessChannelBuilder.forName(serverName).directExecutor().build();
        return new InternalWorkerClient(channel);
    }

    public ManagedChannel channel() {
        return channel;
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
