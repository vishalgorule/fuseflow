package io.fuseflow.sdk.workflow;

/**
 * Handle to a durable workflow timer.
 */
public final class TimerHandle {

    private final String timerId;
    private final WorkflowContext context;
    private boolean cancelRequested;

    TimerHandle(String timerId, WorkflowContext context) {
        this.timerId = timerId;
        this.context = context;
    }

    public String timerId() {
        return timerId;
    }

    public void cancel() {
        if (!cancelRequested) {
            cancelRequested = true;
            context.cancelTimer(this);
        }
    }
}
