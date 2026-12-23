package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.PartitionLease;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Partition-scoped matching storage: ownership lease and durable task backlog.
 */
public interface TaskStore {

    Partition getPartition(UUID namespaceId, String queueName, String partitionKey);

    /**
     * Conditional claim, creating the partition row if absent. Null if another owner holds it.
     */
    Partition claimPartition(
            UUID namespaceId, String queueName, String partitionKey, String ownerId, Duration ttl);

    int renewPartitions(String ownerId, List<PartitionLease> leases, Duration ttl);

    boolean releasePartition(
            UUID namespaceId, String queueName, String partitionKey, String ownerId, long rangeId);

    /**
     * Durable idempotent enqueue by task id. Fails with ResourceExhausted at the backlog cap.
     */
    void enqueue(MatchingTask task);

    /**
     * Atomically claims up to {@code maxCount} ready tasks and marks them dispatched.
     */
    List<MatchingTask> poll(
            UUID namespaceId,
            String queueName,
            String partitionKey,
            int maxCount,
            Duration deliveryLease);

    /**
     * Removes a task.
     */
    boolean ack(UUID namespaceId, String queueName, String partitionKey, UUID taskId);

    /**
     * Returns dispatched tasks whose delivery lease has expired to ready state.
     */
    int expireDispatched(UUID namespaceId, String queueName, String partitionKey, Instant now);

    BacklogStats backlogStats(UUID namespaceId, String queueName, String partitionKey);
}
