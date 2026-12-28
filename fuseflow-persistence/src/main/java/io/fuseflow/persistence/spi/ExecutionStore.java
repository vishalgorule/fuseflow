package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ExecutionUpdateResult;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardChecksum;
import io.fuseflow.persistence.spi.model.ShardSnapshot;
import io.fuseflow.persistence.spi.model.ShardChecksum;
import io.fuseflow.persistence.spi.model.ShardSnapshot;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Shard-scoped execution storage. All writes are atomic and fenced by the shard range id.
 */
public interface ExecutionStore {

    ShardState getShardState(int shardId);

    /**
     * Conditional claim. Returns the new state with incremented range id, or null if held.
     */
    ShardState claimShard(int shardId, String ownerId, Duration ttl);

    /**
     * Batch lease renewal. Returns the number of leases renewed.
     */
    int renewShards(String ownerId, List<ShardLease> leases, Duration ttl);

    boolean releaseShard(int shardId, String ownerId, long rangeId);

    /**
     * Returns ownership state for all shards, used by the rebalance coordinator.
     */
    List<ShardState> listShardStates();

    CurrentExecution getCurrentExecution(int shardId, UUID namespaceId, String workflowId);

    /**
     * Returns null if the execution does not exist.
     */
    ExecutionLoad loadExecution(int shardId, UUID namespaceId, String workflowId, UUID runId);

    /**
     * Atomically creates the run, current pointer, events, shard tasks, and request ID record.
     * Validates the shard range id, request ID deduplication, reuse policy, and conflict policy in
     * the same transaction. An active request ID returns the existing run before conflict checks.
     */
    CreateExecutionResult createExecution(CreateExecutionRequest request);

    /**
     * Conditional transition write. Fails with {@link StoreException.Fenced} on a stale range id and
     * with {@link StoreException.Conflict} on a version mismatch. No partial write is kept.
     */
    ExecutionUpdateResult updateExecution(ExecutionUpdateRequest request);

    /**
     * Paged immutable history read. {@code toEventId} is inclusive; {@code maxBytes} >= 1.
     */
    List<HistoryEvent> getHistory(
            int shardId,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            long toEventId,
            int maxBytes);

    /**
     * Idempotent by dedupe key. Returns tasks with task ids.
     */
    List<ShardTask> appendShardTasks(int shardId, List<ShardTask> tasks);

    /**
     * Claims ready tasks of the given kinds for a short lease. Does not hold a transaction while the
     * caller processes them.
     */
    List<ShardTask> pollShardTasks(int shardId, Set<ShardTaskKind> kinds, Instant now, int limit);

    /**
     * Marks a task done when {@code retryAt} is null; otherwise makes it ready at that time.
     */
    void completeShardTask(int shardId, long taskId, Instant retryAt);

    /**
     * Marks a task failed so that it is no longer polled.
     */
    void failShardTask(int shardId, long taskId);

    /**
     * Retention deletion. With a non-null {@code upToEventId}, deletes history and snapshots up to
     * that event. With null, deletes the whole execution, its current pointer, tasks, history, and
     * request ID dedupe records. Returns the number of history events deleted.
     */
    int deleteExecutionData(
            int shardId, UUID namespaceId, String workflowId, UUID runId, Long upToEventId);

    /**
     * Exports every execution row of one shard as a consistent snapshot. Used by the shard move
     * worker; optional for backends that do not support shard groups.
     */
    default ShardSnapshot exportShard(int shardId) {
        throw new UnsupportedOperationException("Shard export is not supported by this store");
    }

    /**
     * Replaces all execution rows of one shard with the given snapshot. Must be idempotent so a
     * crash during a shard move can repeat the copy step safely.
     */
    default void importShard(ShardSnapshot snapshot) {
        throw new UnsupportedOperationException("Shard import is not supported by this store");
    }

    /**
     * Returns row counts and a deterministic digest for one shard.
     */
    default ShardChecksum checksumShard(int shardId) {
        throw new UnsupportedOperationException("Shard checksum is not supported by this store");
    }

    /**
     * Deletes every execution row of one shard after a move flip and safety window.
     */
    default void deleteShardData(int shardId) {
        throw new UnsupportedOperationException("Shard delete is not supported by this store");
    }

    /**
     * Fences the current owner of a shard, clears the lease, and raises {@code range_id}. Returns
     * the new shard state with {@code owner_id} null.
     */
    default ShardState fenceShard(int shardId) {
        throw new UnsupportedOperationException("Shard fencing is not supported by this store");
    }

    /**
     * Raises {@code range_id} on a shard to a value higher than {@code minRangeId} and clears any
     * owner. Used when a moved shard activates on its new shard group.
     */
    default ShardState raiseShardRange(int shardId, long minRangeId) {
        throw new UnsupportedOperationException("Shard range update is not supported by this store");
    }

    /**
     * Releases ownership of one shard without knowing the old owner, used by graceful drain and
     * rebalance. Returns true when an owner was cleared.
     */
    default boolean releaseOwnedShard(int shardId) {
        throw new UnsupportedOperationException("Shard release is not supported by this store");
    }
}
