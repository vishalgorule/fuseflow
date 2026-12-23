package io.fuseflow.persistence.spi.model;

/**
 * A shard lease held by an owner, for batch renewal.
 */
public record ShardLease(int shardId, long rangeId) {
}
