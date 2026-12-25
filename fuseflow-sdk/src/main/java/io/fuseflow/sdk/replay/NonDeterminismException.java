package io.fuseflow.sdk.replay;

/**
 * Raised when replayed workflow commands do not match the recorded command sequence.
 */
public final class NonDeterminismException extends ReplayException {

    public NonDeterminismException(String message) {
        super(message);
    }
}
