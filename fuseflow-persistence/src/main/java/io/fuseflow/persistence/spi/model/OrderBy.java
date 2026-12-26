package io.fuseflow.persistence.spi.model;

/**
 * Supported visibility list orderings. A (workflow_id, run_id) tiebreaker is always applied.
 */
public enum OrderBy {
    START_TIME_DESC,
    START_TIME_ASC,
    CLOSE_TIME_DESC,
    CLOSE_TIME_ASC,
    EXECUTION_TIME_DESC,
    EXECUTION_TIME_ASC,
    HISTORY_LENGTH_DESC,
    HISTORY_LENGTH_ASC,
    WORKFLOW_ID_ASC,
    WORKFLOW_ID_DESC
}
