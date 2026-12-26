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

    public static final String SHARD_TASK_ADD_WORKFLOW_TASK = "AddWorkflowTask";
    public static final String SHARD_TASK_ADD_ACTIVITY_TASK = "AddActivityTask";
    public static final String SHARD_TASK_VISIBILITY_UPSERT = "VisibilityUpsert";
    public static final String SHARD_TASK_REPLICATION_RECORD = "ReplicationRecord";
    public static final String SHARD_TASK_WORKFLOW_TASK_TIMEOUT = "WorkflowTaskTimeout";
    public static final String SHARD_TASK_STICKY_TIMEOUT = "StickyScheduleToStartTimeout";
    public static final String SHARD_TASK_ACTIVITY_TIMEOUT = "ActivityTimeout";
    public static final String SHARD_TASK_ACTIVITY_RETRY = "ActivityRetry";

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
