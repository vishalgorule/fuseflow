package io.fuseflow.contracts.model;

/** Outcome of a workflow query. One of result or failure is set. */
public record QueryWorkflowResult(Object result, Object failure) {
}
