package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * Mutable-state snapshot of an execution at an event id.
 */
public record ExecutionSnapshot(long snapshotEventId, String stateJson, Instant createdAt) {
}
