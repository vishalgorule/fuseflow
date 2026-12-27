package io.fuseflow.contracts.model;

/**
 * Workflow run state.
 */
public enum WorkflowStatus {
    RUNNING,
    COMPLETED,
    FAILED,
    CANCELED,
    TERMINATED,
    TIMED_OUT,
    CONTINUED_AS_NEW;

    public boolean isClosed() {
        return this != RUNNING;
    }
}
