package io.fuseflow.history.matching;

/**
 * JSON field names used by matching task payloads.
 */
public final class MatchingFields {

    public static final String NAMESPACE_ID = "namespaceId";
    public static final String WORKFLOW_ID = "workflowId";
    public static final String RUN_ID = "runId";
    public static final String WORKFLOW_TYPE = "workflowType";
    public static final String TASK_QUEUE = "taskQueue";
    public static final String ACTIVITY_ID = "activityId";
    public static final String ACTIVITY_TYPE = "activityType";
    public static final String INPUT = "input";
    public static final String SCHEDULED_EVENT_ID = "scheduledEventId";
    public static final String ATTEMPT = "attempt";
    public static final String START_TO_CLOSE_TIMEOUT_MS = "startToCloseTimeoutMs";
    public static final String SCHEDULE_TO_CLOSE_TIMEOUT_MS = "scheduleToCloseTimeoutMs";
    public static final String HEARTBEAT_TIMEOUT_MS = "heartbeatTimeoutMs";
    public static final String RETRY_POLICY_JSON = "retryPolicyJson";

    private MatchingFields() {
    }
}
