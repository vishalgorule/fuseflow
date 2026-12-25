package io.fuseflow.sdk.replay;

/**
 * Raised when a workflow history cannot be replayed.
 */
public class ReplayException extends RuntimeException {

    public ReplayException(String message) {
        super(message);
    }

    public ReplayException(String message, Throwable cause) {
        super(message, cause);
    }
}
