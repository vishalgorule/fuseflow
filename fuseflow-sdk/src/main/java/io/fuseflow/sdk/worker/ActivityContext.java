package io.fuseflow.sdk.worker;

/**
 * Context bound to the thread that runs an activity attempt. Activity code can send heartbeats and
 * check cancellation through it.
 */
public final class ActivityContext {

    private static final ThreadLocal<ActivityContext> CURRENT = new ThreadLocal<>();

    private final Worker worker;
    private final String taskToken;
    private final String workflowId;
    private final String runId;
    private final String activityId;
    private final String activityType;
    private final int attempt;
    private final Object heartbeatDetails;
    private final String idempotencyKey;
    private volatile boolean cancelRequested;

    ActivityContext(
            Worker worker,
            String taskToken,
            String workflowId,
            String runId,
            String activityId,
            String activityType,
            int attempt,
            Object heartbeatDetails,
            boolean cancelRequested,
            String idempotencyKey) {
        this.worker = worker;
        this.taskToken = taskToken;
        this.workflowId = workflowId;
        this.runId = runId;
        this.activityId = activityId;
        this.activityType = activityType;
        this.attempt = attempt;
        this.heartbeatDetails = heartbeatDetails;
        this.idempotencyKey = idempotencyKey;
        this.cancelRequested = cancelRequested;
    }

    public static ActivityContext current() {
        ActivityContext context = CURRENT.get();
        if (context == null) {
            throw new IllegalStateException("No activity context is bound to this thread");
        }
        return context;
    }

    static ActivityContext install(ActivityContext context) {
        ActivityContext previous = CURRENT.get();
        CURRENT.set(context);
        return previous;
    }

    static void restore(ActivityContext previous) {
        if (previous == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(previous);
        }
    }

    /** Sends a heartbeat to the server and returns true when cancellation is requested. */
    public boolean heartbeat(Object details) {
        boolean requested = worker.recordHeartbeat(taskToken, details);
        if (requested) {
            cancelRequested = true;
        }
        return cancelRequested;
    }

    public boolean isCancellationRequested() {
        return cancelRequested;
    }

    void markCancelRequested(boolean value) {
        this.cancelRequested = value;
    }

    public String workflowId() {
        return workflowId;
    }

    public String runId() {
        return runId;
    }

    public String activityId() {
        return activityId;
    }

    public String activityType() {
        return activityType;
    }

    public int attempt() {
        return attempt;
    }

    public Object heartbeatDetails() {
        return heartbeatDetails;
    }

    /** Stable key for this activity schedule, shared by all attempts. */
    public String idempotencyKey() {
        return idempotencyKey;
    }
}
