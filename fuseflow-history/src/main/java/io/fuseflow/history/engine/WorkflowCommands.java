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

    static final Set<String> TERMINAL =
            Set.of(COMPLETE_WORKFLOW_EXECUTION, FAIL_WORKFLOW_EXECUTION, CANCEL_WORKFLOW_EXECUTION);
    static final Set<String> KNOWN =
            Set.of(
                    SCHEDULE_ACTIVITY_TASK,
                    COMPLETE_WORKFLOW_EXECUTION,
                    FAIL_WORKFLOW_EXECUTION,
                    CANCEL_WORKFLOW_EXECUTION);

    private WorkflowCommands() {
    }
}
