package io.fuseflow.contracts.rpc;

import com.google.protobuf.ByteString;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.internal.v1.InternalCallRequest;
import io.fuseflow.internal.v1.InternalCallResponse;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Shared encoding and error mapping for the internal JSON-over-gRPC calls.
 */
public final class InternalRpc {

    private InternalRpc() {
    }

    public static InternalCallRequest request(String operation, Object payload) {
        InternalCallRequest.Builder builder = InternalCallRequest.newBuilder().setOperation(operation);
        if (payload != null) {
            builder.setPayload(ByteString.copyFromUtf8(Json.write(payload)));
        }
        return builder.build();
    }

    public static <T> T decode(InternalCallResponse response, Class<T> type) {
        if (!response.getPresent()) {
            return null;
        }
        return Json.read(response.getPayload().toStringUtf8(), type);
    }

    public static boolean hasPayload(InternalCallResponse response) {
        return response.getPresent();
    }

    public static StatusRuntimeException toStatus(Throwable error) {
        if (error instanceof HistoryException history) {
            return statusFor(history.code())
                    .withDescription(history.getMessage())
                    .withCause(history)
                    .asRuntimeException();
        }
        return Status.INTERNAL
                .withDescription("Internal server error")
                .withCause(error)
                .asRuntimeException();
    }

    public static RuntimeException toRuntime(StatusRuntimeException error) {
        Status.Code code = error.getStatus().getCode();
        String message =
                error.getStatus().getDescription() == null
                        ? error.getMessage()
                        : error.getStatus().getDescription();
        return new HistoryException(fromStatus(code), message);
    }

    public static boolean isRetryable(StatusRuntimeException error) {
        Status.Code code = error.getStatus().getCode();
        return code == Status.Code.UNAVAILABLE
                || code == Status.Code.DEADLINE_EXCEEDED
                || code == Status.Code.RESOURCE_EXHAUSTED;
    }

    public static boolean isNotFound(StatusRuntimeException error) {
        return error.getStatus().getCode() == Status.Code.NOT_FOUND;
    }

    private static Status statusFor(Code code) {
        return switch (code) {
            case INVALID_ARGUMENT -> Status.INVALID_ARGUMENT;
            case NOT_FOUND -> Status.NOT_FOUND;
            case ALREADY_EXISTS -> Status.ALREADY_EXISTS;
            case FAILED_PRECONDITION -> Status.FAILED_PRECONDITION;
            case RESOURCE_EXHAUSTED -> Status.RESOURCE_EXHAUSTED;
            case DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED;
            case UNAVAILABLE, OWNER_MISMATCH -> Status.UNAVAILABLE;
            case NONDETERMINISTIC -> Status.FAILED_PRECONDITION;
            case UNAUTHENTICATED -> Status.UNAUTHENTICATED;
            case PERMISSION_DENIED -> Status.PERMISSION_DENIED;
            case UNIMPLEMENTED -> Status.UNIMPLEMENTED;
        };
    }

    private static Code fromStatus(Status.Code code) {
        return switch (code) {
            case INVALID_ARGUMENT -> Code.INVALID_ARGUMENT;
            case NOT_FOUND -> Code.NOT_FOUND;
            case ALREADY_EXISTS -> Code.ALREADY_EXISTS;
            case FAILED_PRECONDITION -> Code.FAILED_PRECONDITION;
            case RESOURCE_EXHAUSTED -> Code.RESOURCE_EXHAUSTED;
            case DEADLINE_EXCEEDED -> Code.DEADLINE_EXCEEDED;
            case UNAVAILABLE -> Code.UNAVAILABLE;
            case UNAUTHENTICATED -> Code.UNAUTHENTICATED;
            case PERMISSION_DENIED -> Code.PERMISSION_DENIED;
            case UNIMPLEMENTED -> Code.UNIMPLEMENTED;
            default -> Code.UNAVAILABLE;
        };
    }
}
