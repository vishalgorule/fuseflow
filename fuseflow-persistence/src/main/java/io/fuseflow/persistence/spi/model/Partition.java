package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Ownership state of a matching partition.
 */
public record Partition(
        UUID namespaceId,
        String queueName,
        String partitionKey,
        String ownerId,
        long rangeId,
        Instant leaseExpiresAt,
        Instant updatedAt) {
}
