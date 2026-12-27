package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.PartitionLease;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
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
     * Fails with Fenced when the caller does not hold the partition lease at {@code rangeId}.
     */
    void enqueue(MatchingTask task, long rangeId);

    /**
     * Atomically claims up to {@code maxCount} ready tasks and marks them dispatched. Fails with
     * Fenced on a stale partition lease.
     */
    default List<MatchingTask> poll(
            UUID namespaceId,
            String queueName,
            String partitionKey,
            long rangeId,
            MatchingTaskKind kind,
            int maxCount,
            Duration deliveryLease) {
        return pollAny(
                namespaceId,
                queueName,
                partitionKey,
                rangeId,
                kind == null ? Set.of() : Set.of(kind),
                maxCount,
                deliveryLease);
    }

    /**
     * Atomically claims ready tasks whose kind is in {@code kinds} (empty means all kinds). Used
     * by workflow pollers that accept both workflow tasks and query tasks.
     */
    List<MatchingTask> pollAny(
            UUID namespaceId,
            String queueName,
            String partitionKey,
            long rangeId,
            Set<MatchingTaskKind> kinds,
            int maxCount,
            Duration deliveryLease);

    /**
     * Removes a task. Fails with Fenced on a stale partition lease.
     */
    boolean ack(UUID namespaceId, String queueName, String partitionKey, UUID taskId, long rangeId);

    /**
     * Returns dispatched tasks whose delivery lease has expired to ready state. Fails with Fenced
     * on a stale partition lease.
     */
    int expireDispatched(
            UUID namespaceId, String queueName, String partitionKey, long rangeId, Instant now);

    BacklogStats backlogStats(UUID namespaceId, String queueName, String partitionKey);

    /**
     * Lists all partition rows for a queue, including sticky partitions.
     */
    List<Partition> listPartitions(UUID namespaceId, String queueName);

    /**
     * Lists all partition ownership rows, used by the rebalance coordinator.
     */
    List<Partition> listAllPartitions();

    /**
     * Deletes all partition and task rows for a namespace (namespace deletion).
     */
    int deleteNamespace(UUID namespaceId);

    /**
     * Deletes an idle sticky partition and its backlog. Fenced by the partition range id.
     */
    boolean deletePartition(
            UUID namespaceId, String queueName, String partitionKey, long rangeId);
}
