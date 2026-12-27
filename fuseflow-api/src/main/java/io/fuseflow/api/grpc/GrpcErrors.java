package io.fuseflow.api.grpc;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.persistence.spi.StoreException;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Maps history and store errors to canonical gRPC status codes.
 */
final class GrpcErrors {

    private GrpcErrors() {
    }

    static StatusRuntimeException toStatus(Throwable error) {
        if (error instanceof HistoryException history) {
            return statusFor(history.code())
                    .withDescription(history.getMessage())
                    .withCause(history)
                    .asRuntimeException();
        }
        if (error instanceof StoreException.InvalidArgument) {
            return Status.INVALID_ARGUMENT
                    .withDescription(error.getMessage())
                    .withCause(error)
                    .asRuntimeException();
        }
        if (error instanceof StoreException.NotFound) {
            return Status.NOT_FOUND
                    .withDescription(error.getMessage())
                    .withCause(error)
                    .asRuntimeException();
        }
        if (error instanceof StoreException.AlreadyExists) {
            return Status.ALREADY_EXISTS
                    .withDescription(error.getMessage())
                    .withCause(error)
                    .asRuntimeException();
        }
        if (error instanceof StoreException.Conflict) {
            return Status.FAILED_PRECONDITION
                    .withDescription(error.getMessage())
                    .withCause(error)
                    .asRuntimeException();
        }
        if (error instanceof StoreException.ResourceExhausted) {
            return Status.RESOURCE_EXHAUSTED
                    .withDescription(error.getMessage())
                    .withCause(error)
                    .asRuntimeException();
        }
        if (error instanceof StoreException.Fenced) {
            return Status.UNAVAILABLE
                    .withDescription("Shard ownership changed")
                    .withCause(error)
                    .asRuntimeException();
        }
        return Status.INTERNAL
                .withDescription("Internal server error")
                .withCause(error)
                .asRuntimeException();
    }

    private static Status statusFor(HistoryException.Code code) {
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
}
