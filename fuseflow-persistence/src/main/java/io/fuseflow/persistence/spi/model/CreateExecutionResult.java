package io.fuseflow.persistence.spi.model;

import java.util.UUID;

/**
 * Result of an atomic execution start.
 */
public record CreateExecutionResult(
        CreateOutcome outcome, UUID runId, long nextEventId, long recordVersion) {

    public enum CreateOutcome {
        CREATED,
        EXISTING
    }
}
