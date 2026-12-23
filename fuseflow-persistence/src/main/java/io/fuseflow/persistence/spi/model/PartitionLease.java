package io.fuseflow.persistence.spi.model;

import java.util.UUID;

/**
 * A partition lease held by an owner, for batch renewal.
 */
public record PartitionLease(
        UUID namespaceId, String queueName, String partitionKey, long rangeId) {
}
