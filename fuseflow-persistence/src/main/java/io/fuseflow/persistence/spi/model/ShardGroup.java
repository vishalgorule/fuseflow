package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * An execution shard group: one Postgres database that owns a set of shards. {@code weight} is the
 * number of virtual nodes on the consistent hash ring.
 */
public record ShardGroup(
        String groupId, String endpoint, int weight, Status status, Instant addedAt) {

    public enum Status {
        ACTIVE,
        DRAINING,
        RETIRED
    }
}
