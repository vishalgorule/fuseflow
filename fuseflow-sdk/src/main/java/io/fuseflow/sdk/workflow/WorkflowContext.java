package io.fuseflow.sdk.workflow;

/**
 * Context available to workflow code during execution and replay. It generates deterministic
 * activity ids and routes activity calls through the replay engine.
 */
public final class WorkflowContext {

    /**
     * Callback used by the replay engine to schedule or replay an activity.
     */
    public interface ActivityExecutor {
        Object executeActivity(
                String activityId, String activityType, Object input, Class<?> resultType);
    }

    private static final ThreadLocal<WorkflowContext> CURRENT = new ThreadLocal<>();

    private final String workflowId;
    private final String runId;
    private final ActivityExecutor executor;
    private int activitySequence;

    public WorkflowContext(String workflowId, String runId, ActivityExecutor executor) {
        this.workflowId = workflowId;
        this.runId = runId;
        this.executor = executor;
    }

    public static WorkflowContext current() {
        WorkflowContext context = CURRENT.get();
        if (context == null) {
            throw new IllegalStateException("No workflow context is bound to this thread");
        }
        return context;
    }

    public static WorkflowContext install(WorkflowContext context) {
        WorkflowContext previous = CURRENT.get();
        CURRENT.set(context);
        return previous;
    }

    public static void restore(WorkflowContext previous) {
        if (previous == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(previous);
        }
    }

    public String workflowId() {
        return workflowId;
    }

    public String runId() {
        return runId;
    }

    public Object executeActivity(String activityType, Object input) {
        return executeActivity(activityType, input, Object.class);
    }

    public <T> T executeActivity(String activityType, Object input, Class<T> resultType) {
        if (activityType == null || activityType.isBlank()) {
            throw new IllegalArgumentException("activityType is required");
        }
        String activityId = "act-" + (++activitySequence);
        Object result =
                executor.executeActivity(
                        activityId, activityType, input, resultType == null ? Object.class : resultType);
        @SuppressWarnings("unchecked")
        T typed = (T) result;
        return typed;
    }

    public Object executeActivity(Class<?> activityInterface, Object input) {
        return executeActivity(activityInterface, input, Object.class);
    }

    public <T> T executeActivity(
            Class<?> activityInterface, Object input, Class<T> resultType) {
        if (activityInterface == null) {
            throw new IllegalArgumentException("activityInterface is required");
        }
        return executeActivity(activityInterface.getSimpleName(), input, resultType);
    }
}
