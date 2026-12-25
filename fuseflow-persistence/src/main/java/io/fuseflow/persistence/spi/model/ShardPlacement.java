package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * Current owning group of one shard. A shard in {@code MOVING} state cannot be claimed or written
 * until the move flips it back to {@code ACTIVE}.
 */
public record ShardPlacement(
        int shardId, String groupId, Status status, long version, Instant updatedAt) {

    public enum Status {
        ACTIVE,
        MOVING
    }
}
