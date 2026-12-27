package io.fuseflow.contracts.error;

/**
 * Domain error raised by the history core. API and gRPC layers map the code to their status codes.
 */
public class HistoryException extends RuntimeException {

    public enum Code {
        INVALID_ARGUMENT,
        NOT_FOUND,
        ALREADY_EXISTS,
        FAILED_PRECONDITION,
        RESOURCE_EXHAUSTED,
        DEADLINE_EXCEEDED,
        UNAVAILABLE,
        OWNER_MISMATCH,
        NONDETERMINISTIC,
        UNAUTHENTICATED,
        PERMISSION_DENIED,
        UNIMPLEMENTED
    }

    private final Code code;

    public HistoryException(Code code, String message) {
        super(message);
        this.code = code;
    }

    public Code code() {
        return code;
    }
}
