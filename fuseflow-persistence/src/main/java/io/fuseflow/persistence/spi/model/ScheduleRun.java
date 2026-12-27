package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * One schedule fire attempt, recorded idempotently by fire key.
 */
public record ScheduleRun(
        UUID namespaceId,
        String scheduleId,
        Instant fireTime,
        String fireKey,
        String workflowId,
        UUID runId,
        String outcome,
        String message,
        Instant createdAt) {
}
