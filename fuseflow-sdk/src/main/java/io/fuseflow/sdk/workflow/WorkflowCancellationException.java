package io.fuseflow.sdk.workflow;

/**
 * Raised inside workflow code when a cancel request interrupts a wait on an activity, child
 * workflow, or group of promises. Workflow code can catch this exception to run cleanup before it
 * calls {@link WorkflowContext#cancelWorkflow()}.
 */
public final class WorkflowCancellationException extends RuntimeException {

    public WorkflowCancellationException() {
        super("Workflow execution cancellation requested");
    }
}
