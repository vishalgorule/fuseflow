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

    private EventTypes() {
    }
}
