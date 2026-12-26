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
    static final String TIMEOUT_TYPE = "timeoutType";
    static final String RETRY_DELAY_MS = "retryDelayMs";
    static final String NEXT_ATTEMPT_AT = "nextAttemptAt";
    static final String HEARTBEAT_AT = "heartbeatAt";
    static final String HEARTBEAT_DETAILS = "heartbeatDetails";
    static final String LAST_FAILURE = "lastFailure";
    static final String LAST_STARTED_EVENT_ID = "lastStartedEventId";
    static final String WORKFLOW_TASK_TIMEOUT_MS_DEFAULT = "workflowTaskTimeoutMs";
    static final String STICKY_QUEUE_NAME = "stickyQueueName";
    static final String STICKY_SCHEDULE_TO_START_TIMEOUT_MS = "stickyScheduleToStartTimeoutMs";
    static final String STICKY = "sticky";
    static final String PREVIOUS_STARTED_EVENT_ID = "previousStartedEventId";
    static final String CANCEL_REQUESTED = "cancelRequested";
    static final String MATCHING_QUEUE_NAME = "queueName";
    static final String MATCHING_PARTITION_KEY = "partitionKey";
    static final String ERROR_TYPE = "errorType";
    static final String SIGNAL_NAME = "signalName";
    static final String REQUEST_ID = "requestId";
    static final String TIMER_ID = "timerId";
    static final String FIRE_AT = "fireAt";
    static final String START_TO_FIRE_TIMEOUT_MS = "startToFireTimeoutMs";
    static final String UPDATE_ID = "updateId";
    static final String UPDATE_NAME = "updateName";
    static final String UPDATE_STAGE = "stage";
    static final String CHILD_WORKFLOW_ID = "childWorkflowId";
    static final String PARENT_WORKFLOW_ID = "parentWorkflowId";
    static final String PARENT_RUN_ID = "parentRunId";
    static final String PARENT_INITIATED_EVENT_ID = "parentInitiatedEventId";
    static final String PARENT_CLOSE_POLICY = "parentClosePolicy";
    static final String INITIATED_EVENT_ID = "initiatedEventId";
    static final String NEW_RUN_ID = "newRunId";
    static final String CONTINUED_FROM_RUN_ID = "continuedFromRunId";
    static final String CONTINUED_AS_NEW = "continuedAsNew";
    static final String PENDING_TIMERS = "pendingTimers";
    static final String PENDING_CHILDREN = "pendingChildren";
    static final String UPDATES = "updates";
    static final String CANCEL_REQUESTED_FLAG = "cancelRequested";
    static final String CANCEL_REQUESTED_EVENT_ID = "cancelRequestedEventId";
    static final String CHILD_STATUS = "childStatus";
    static final String PARENT_NOTIFY = "parentNotify";
    static final String RESULT_VALUE = "result";
    static final String FAILURE_VALUE = "failure";
    static final String UPDATE_STATUS = "updateStatus";
    static final String ACCEPTED_EVENT_ID = "acceptedEventId";
    static final String COMPLETED_EVENT_ID = "completedEventId";
    static final String REJECTED_EVENT_ID = "rejectedEventId";
    static final String UPDATE_REQUESTED = "REQUESTED";
    static final String UPDATE_ACCEPTED = "ACCEPTED";
    static final String UPDATE_COMPLETED = "COMPLETED";
    static final String UPDATE_REJECTED = "REJECTED";
    static final String MARKER_NAME = "markerName";
    static final String MARKER_DETAILS = "details";

    private HistoryFields() {
    }
}
