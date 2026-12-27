package io.fuseflow.contracts.matching;

/**
 * JSON field names used by matching task payloads.
 */
public final class MatchingFields {

    public static final String NAMESPACE_ID = "namespaceId";
    public static final String WORKFLOW_ID = "workflowId";
    public static final String RUN_ID = "runId";
    public static final String WORKFLOW_TYPE = "workflowType";
    public static final String TASK_QUEUE = "taskQueue";
    public static final String BUILD_ID = "buildId";
    public static final String ACTIVITY_ID = "activityId";
    public static final String ACTIVITY_TYPE = "activityType";
    public static final String INPUT = "input";
    public static final String SCHEDULED_EVENT_ID = "scheduledEventId";
    public static final String ATTEMPT = "attempt";
    public static final String START_TO_CLOSE_TIMEOUT_MS = "startToCloseTimeoutMs";
    public static final String SCHEDULE_TO_CLOSE_TIMEOUT_MS = "scheduleToCloseTimeoutMs";
    public static final String HEARTBEAT_TIMEOUT_MS = "heartbeatTimeoutMs";
    public static final String RETRY_POLICY_JSON = "retryPolicyJson";
    public static final String SCHEDULE_TO_START_TIMEOUT_MS = "scheduleToStartTimeoutMs";
    public static final String STICKY_QUEUE_NAME = "stickyQueueName";
    public static final String STICKY_SCHEDULE_TO_START_TIMEOUT_MS = "stickyScheduleToStartTimeoutMs";
    public static final String PREVIOUS_STARTED_EVENT_ID = "previousStartedEventId";
    public static final String WORKFLOW_TASK_TIMEOUT_MS = "workflowTaskTimeoutMs";
    public static final String IDEMPOTENCY_KEY = "idempotencyKey";
    public static final String DELIVERY_LEASE_MS = "deliveryLeaseMs";
    public static final String QUERY_ID = "queryId";
    public static final String QUERY_TYPE = "queryType";
    public static final String QUERY_ARGS = "queryArgs";
    public static final String STRONG = "strong";

    private MatchingFields() {
    }
}
