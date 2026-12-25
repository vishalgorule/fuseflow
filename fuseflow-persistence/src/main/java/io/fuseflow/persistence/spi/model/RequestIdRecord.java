package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Start request idempotency record. The record has no TTL and is removed only with the run at
 * retention.
 */
public record RequestIdRecord(
        UUID namespaceId,
        String workflowId,
        String requestId,
        UUID runId,
        Instant createdAt) {
}
