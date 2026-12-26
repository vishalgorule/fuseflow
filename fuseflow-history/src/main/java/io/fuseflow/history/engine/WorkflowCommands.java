package io.fuseflow.history.engine;

import java.util.Set;

/**
 * Workflow command type names supported in M2.
 */
final class WorkflowCommands {

    static final String SCHEDULE_ACTIVITY_TASK = "ScheduleActivityTask";
    static final String COMPLETE_WORKFLOW_EXECUTION = "CompleteWorkflowExecution";
    static final String FAIL_WORKFLOW_EXECUTION = "FailWorkflowExecution";
    static final String CANCEL_WORKFLOW_EXECUTION = "CancelWorkflowExecution";
    static final String REQUEST_CANCEL_ACTIVITY_TASK = "RequestCancelActivityTask";
    static final String START_TIMER = "StartTimer";
    static final String CANCEL_TIMER = "CancelTimer";
    static final String START_CHILD_WORKFLOW_EXECUTION = "StartChildWorkflowExecution";
    static final String CONTINUE_AS_NEW_WORKFLOW_EXECUTION = "ContinueAsNewWorkflowExecution";
    static final String UPSERT_WORKFLOW_SEARCH_ATTRIBUTES = "UpsertWorkflowSearchAttributes";
    static final String ACCEPT_WORKFLOW_UPDATE = "AcceptWorkflowUpdate";
    static final String REJECT_WORKFLOW_UPDATE = "RejectWorkflowUpdate";
    static final String COMPLETE_WORKFLOW_UPDATE = "CompleteWorkflowUpdate";
    static final String RECORD_MARKER = "RecordMarker";
    static final String SIGNAL_EXTERNAL_WORKFLOW_EXECUTION = "SignalExternalWorkflowExecution";
    static final String REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION =
            "RequestCancelExternalWorkflowExecution";

    static final Set<String> TERMINAL =
            Set.of(
                    COMPLETE_WORKFLOW_EXECUTION,
                    FAIL_WORKFLOW_EXECUTION,
                    CANCEL_WORKFLOW_EXECUTION,
                    CONTINUE_AS_NEW_WORKFLOW_EXECUTION);
    static final Set<String> KNOWN =
            Set.of(
                    SCHEDULE_ACTIVITY_TASK,
                    COMPLETE_WORKFLOW_EXECUTION,
                    FAIL_WORKFLOW_EXECUTION,
                    CANCEL_WORKFLOW_EXECUTION,
                    REQUEST_CANCEL_ACTIVITY_TASK,
                    START_TIMER,
                    CANCEL_TIMER,
                    START_CHILD_WORKFLOW_EXECUTION,
                    CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
                    UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
                    ACCEPT_WORKFLOW_UPDATE,
                    REJECT_WORKFLOW_UPDATE,
                    COMPLETE_WORKFLOW_UPDATE,
                    RECORD_MARKER,
                    SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
                    REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION);

    private WorkflowCommands() {
    }
}
