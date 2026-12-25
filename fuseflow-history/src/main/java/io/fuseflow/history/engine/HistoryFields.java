package io.fuseflow.history.engine;

/**
 * JSON field names used by history events, snapshots, task tokens, and transfer payloads.
 */
final class HistoryFields {

    static final String NAMESPACE_ID = "namespaceId";
    static final String WORKFLOW_ID = "workflowId";
    static final String RUN_ID = "runId";
    static final String WORKFLOW_TYPE = "workflowType";
    static final String TASK_QUEUE = "taskQueue";
    static final String SCHEDULED_EVENT_ID = "scheduledEventId";
    static final String STARTED_EVENT_ID = "startedEventId";
    static final String ATTEMPT = "attempt";
    static final String SCHEDULED_TIME = "scheduledTime";
    static final String STARTED_TIME = "startedTime";
    static final String IDENTITY = "identity";
    static final String ACTIVITY_ID = "activityId";
    static final String ACTIVITY_TYPE = "activityType";
    static final String INPUT = "input";
    static final String RESULT = "result";
    static final String FAILURE = "failure";
    static final String DETAILS = "details";
    static final String CAUSE = "cause";
    static final String REASON = "reason";
    static final String START_TO_CLOSE_TIMEOUT_MS = "startToCloseTimeoutMs";
    static final String SCHEDULE_TO_START_TIMEOUT_MS = "scheduleToStartTimeoutMs";
    static final String SCHEDULE_TO_CLOSE_TIMEOUT_MS = "scheduleToCloseTimeoutMs";
    static final String HEARTBEAT_TIMEOUT_MS = "heartbeatTimeoutMs";
    static final String RETRY_POLICY = "retryPolicy";
    static final String RETRY_POLICY_JSON = "retryPolicyJson";
    static final String RETRY_STATE = "retryState";
    static final String IDEMPOTENCY_KEY = "idempotencyKey";
    static final String WORKFLOW_EXECUTION_TIMEOUT_MS = "workflowExecutionTimeoutMs";
    static final String WORKFLOW_RUN_TIMEOUT_MS = "workflowRunTimeoutMs";
    static final String WORKFLOW_TASK_TIMEOUT_MS = "workflowTaskTimeoutMs";
    static final String MEMO = "memo";
    static final String SEARCH_ATTRIBUTES = "searchAttributes";
    static final String BUILD_ID = "buildId";
    static final String STARTED = "started";
    static final String OPEN_WORKFLOW_TASK = "openWorkflowTask";
    static final String PENDING_ACTIVITIES = "pendingActivities";
    static final String KIND = "kind";
    static final String MATCHING_TASK_ID = "matchingTaskId";
    static final String QUEUE_NAME = "queueName";
    static final String PARTITION_KEY = "partitionKey";
    static final String EVENTS = "events";

    private HistoryFields() {
    }
}
