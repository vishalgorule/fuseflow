package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * Backlog counters for a matching partition.
 */
public record BacklogStats(long readyCount, long dispatchedCount, Instant oldestReadyAt) {
}
