package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Start request idempotency record.
 */
public record RequestIdRecord(
        UUID namespaceId,
        String workflowId,
        String requestId,
        UUID runId,
        Instant createdAt,
        Instant expiresAt) {
}
