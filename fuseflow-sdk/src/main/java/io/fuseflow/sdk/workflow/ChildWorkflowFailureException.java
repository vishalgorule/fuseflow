package io.fuseflow.sdk.workflow;

/**
 * Raised when a child workflow completes with a failure, cancellation, or timeout.
 */
public final class ChildWorkflowFailureException extends RuntimeException {

    private final Object failure;

    public ChildWorkflowFailureException(String message, Object failure) {
        super(message);
        this.failure = failure;
    }

    public Object failure() {
        return failure;
    }
}
