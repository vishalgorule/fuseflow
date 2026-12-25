package io.fuseflow.sdk.replay;

/**
 * Raised into workflow code when a replayed activity attempt ended with a failure, timeout, or
 * cancellation.
 */
public class ActivityFailureException extends RuntimeException {

    private final Object failure;

    public ActivityFailureException(String message, Object failure) {
        super(message);
        this.failure = failure;
    }

    public Object failure() {
        return failure;
    }
}
