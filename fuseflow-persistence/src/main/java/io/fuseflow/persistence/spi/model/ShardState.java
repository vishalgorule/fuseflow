package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * Ownership state of a history shard. {@code rangeId} is the fencing token.
 */
public record ShardState(
        int shardId, long rangeId, String ownerId, Instant leaseExpiresAt, Instant updatedAt) {
}
