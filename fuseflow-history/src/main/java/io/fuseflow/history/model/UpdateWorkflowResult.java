package io.fuseflow.history.model;

/** Durable update outcome: stage is ACCEPTED, COMPLETED, or REJECTED. */
public record UpdateWorkflowResult(
        String updateId, String stage, Object result, Object failure) {
}
