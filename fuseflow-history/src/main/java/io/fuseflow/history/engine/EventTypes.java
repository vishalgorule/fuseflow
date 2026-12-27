package io.fuseflow.history.engine;

/**
 * History event type names from the domain model document.
 */
final class EventTypes {

    public static final String WORKFLOW_EXECUTION_STARTED = "WorkflowExecutionStarted";
    public static final String WORKFLOW_TASK_SCHEDULED = "WorkflowTaskScheduled";
    public static final String WORKFLOW_TASK_STARTED = "WorkflowTaskStarted";
    public static final String WORKFLOW_TASK_COMPLETED = "WorkflowTaskCompleted";
    public static final String WORKFLOW_TASK_FAILED = "WorkflowTaskFailed";
    public static final String WORKFLOW_TASK_TIMED_OUT = "WorkflowTaskTimedOut";
    public static final String WORKFLOW_EXECUTION_COMPLETED = "WorkflowExecutionCompleted";
    public static final String WORKFLOW_EXECUTION_FAILED = "WorkflowExecutionFailed";
    public static final String WORKFLOW_EXECUTION_CANCELED = "WorkflowExecutionCanceled";
    public static final String WORKFLOW_EXECUTION_TERMINATED = "WorkflowExecutionTerminated";
    public static final String ACTIVITY_TASK_SCHEDULED = "ActivityTaskScheduled";
    public static final String ACTIVITY_TASK_STARTED = "ActivityTaskStarted";
    public static final String ACTIVITY_TASK_COMPLETED = "ActivityTaskCompleted";
    public static final String ACTIVITY_TASK_FAILED = "ActivityTaskFailed";
    public static final String ACTIVITY_TASK_CANCELED = "ActivityTaskCanceled";
    public static final String ACTIVITY_TASK_TIMED_OUT = "ActivityTaskTimedOut";
    public static final String ACTIVITY_TASK_CANCEL_REQUESTED = "ActivityTaskCancelRequested";
    public static final String WORKFLOW_EXECUTION_SIGNALED = "WorkflowExecutionSignaled";
    public static final String WORKFLOW_EXECUTION_CANCEL_REQUESTED =
            "WorkflowExecutionCancelRequested";
    public static final String TIMER_STARTED = "TimerStarted";
    public static final String TIMER_FIRED = "TimerFired";
    public static final String TIMER_CANCELED = "TimerCanceled";
    public static final String WORKFLOW_EXECUTION_UPDATE_ACCEPTED =
            "WorkflowExecutionUpdateAccepted";
    public static final String WORKFLOW_EXECUTION_UPDATE_REJECTED =
            "WorkflowExecutionUpdateRejected";
    public static final String WORKFLOW_EXECUTION_UPDATE_COMPLETED =
            "WorkflowExecutionUpdateCompleted";
    public static final String START_CHILD_WORKFLOW_EXECUTION_INITIATED =
            "StartChildWorkflowExecutionInitiated";
    public static final String START_CHILD_WORKFLOW_EXECUTION_FAILED =
            "StartChildWorkflowExecutionFailed";
    public static final String CHILD_WORKFLOW_EXECUTION_STARTED = "ChildWorkflowExecutionStarted";
    public static final String CHILD_WORKFLOW_EXECUTION_COMPLETED =
            "ChildWorkflowExecutionCompleted";
    public static final String CHILD_WORKFLOW_EXECUTION_FAILED = "ChildWorkflowExecutionFailed";
    public static final String CHILD_WORKFLOW_EXECUTION_CANCELED = "ChildWorkflowExecutionCanceled";
    public static final String CHILD_WORKFLOW_EXECUTION_TIMED_OUT = "ChildWorkflowExecutionTimedOut";
    public static final String CHILD_WORKFLOW_EXECUTION_TERMINATED =
            "ChildWorkflowExecutionTerminated";
    public static final String WORKFLOW_EXECUTION_CONTINUED_AS_NEW =
            "WorkflowExecutionContinuedAsNew";
    public static final String WORKFLOW_EXECUTION_TIMED_OUT = "WorkflowExecutionTimedOut";
    public static final String UPSERT_WORKFLOW_SEARCH_ATTRIBUTES =
            "UpsertWorkflowSearchAttributes";
    public static final String MARKER_RECORDED = "MarkerRecorded";
    public static final String SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED =
            "SignalExternalWorkflowExecutionInitiated";
    public static final String REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED =
            "RequestCancelExternalWorkflowExecutionInitiated";

    public static final String SHARD_TASK_ADD_WORKFLOW_TASK = "AddWorkflowTask";
    public static final String SHARD_TASK_ADD_ACTIVITY_TASK = "AddActivityTask";
    public static final String SHARD_TASK_VISIBILITY_UPSERT = "VisibilityUpsert";
    public static final String SHARD_TASK_REPLICATION_RECORD = "ReplicationRecord";
    public static final String SHARD_TASK_WORKFLOW_TASK_TIMEOUT = "WorkflowTaskTimeout";
    public static final String SHARD_TASK_STICKY_TIMEOUT = "StickyScheduleToStartTimeout";
    public static final String SHARD_TASK_ACTIVITY_TIMEOUT = "ActivityTimeout";
    public static final String SHARD_TASK_ACTIVITY_RETRY = "ActivityRetry";
    public static final String SHARD_TASK_TIMER_FIRE = "TimerFire";
    public static final String SHARD_TASK_RUN_TIMEOUT = "RunTimeout";
    public static final String SHARD_TASK_RETENTION = "RetentionTimer";
    public static final String SHARD_TASK_START_CHILD = "StartChildWorkflow";
    public static final String SHARD_TASK_NOTIFY_PARENT = "NotifyParent";
    public static final String SHARD_TASK_PARENT_CLOSE = "ParentClose";
    public static final String SHARD_TASK_REPLY_CHILD_STARTED = "ReplyChildStarted";
    public static final String SHARD_TASK_REPLY_CHILD_START_FAILED = "ReplyChildStartFailed";
    public static final String SHARD_TASK_SIGNAL_EXTERNAL = "SignalExternal";
    public static final String SHARD_TASK_CANCEL_EXTERNAL = "CancelExternal";

    public static final String PARENT_CLOSE_TERMINATE = "TERMINATE";
    public static final String PARENT_CLOSE_REQUEST_CANCEL = "REQUEST_CANCEL";
    public static final String PARENT_CLOSE_ABANDON = "ABANDON";

    public static final String PARENT_EVENT_COMPLETED = "COMPLETED";
    public static final String PARENT_EVENT_FAILED = "FAILED";
    public static final String PARENT_EVENT_CANCELED = "CANCELED";
    public static final String PARENT_EVENT_TIMED_OUT = "TIMED_OUT";
    public static final String PARENT_EVENT_TERMINATED = "TERMINATED";

    public static final String TIMEOUT_START_TO_CLOSE = "START_TO_CLOSE";
    public static final String TIMEOUT_HEARTBEAT = "HEARTBEAT";
    public static final String TIMEOUT_SCHEDULE_TO_START = "SCHEDULE_TO_START";
    public static final String TIMEOUT_SCHEDULE_TO_CLOSE = "SCHEDULE_TO_CLOSE";

    public static final String RETRY_STATE_RETRY = "RETRY";
    public static final String RETRY_STATE_RETRY_EXHAUSTED = "RETRY_EXHAUSTED";
    public static final String RETRY_STATE_NON_RETRYABLE = "NON_RETRYABLE_FAILURE";
    public static final String RETRY_STATE_SCHEDULE_TO_CLOSE = "SCHEDULE_TO_CLOSE";
    public static final String RETRY_STATE_CANCELED = "CANCELED";
    public static final String RETRY_STATE_COMPLETED = "COMPLETED";

    private EventTypes() {
    }
}
