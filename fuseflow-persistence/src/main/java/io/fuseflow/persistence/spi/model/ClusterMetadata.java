package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Cluster-wide shard topology metadata. {@code shardCount} is fixed at creation; {@code ringVersion}
 * increments on every shard group change.
 */
public record ClusterMetadata(
        UUID clusterId, int shardCount, long ringVersion, Instant createdAt, String schemaVersion) {
}
