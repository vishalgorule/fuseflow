package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks the shards this node owns and keeps their leases alive.
 */
final class ShardOwnership {

    private static final Logger log = LoggerFactory.getLogger(ShardOwnership.class);

    private final ExecutionStore executionStore;
    private final String nodeId;
    private final Duration leaseTtl;
    private final int maxOwnedShards;
    private final Map<Integer, Long> ownedShards = new ConcurrentHashMap<>();

    ShardOwnership(ExecutionStore executionStore, String nodeId, Duration leaseTtl) {
        this(executionStore, nodeId, leaseTtl, 0);
    }

    ShardOwnership(
            ExecutionStore executionStore, String nodeId, Duration leaseTtl, int maxOwnedShards) {
        this.executionStore = executionStore;
        this.nodeId = nodeId;
        this.leaseTtl = leaseTtl;
        this.maxOwnedShards = maxOwnedShards;
    }

    long ensureOwned(int shardId) {
        Long owned = ownedShards.get(shardId);
        if (owned != null) {
            return owned;
        }
        requireCapacity();
        ShardState state = executionStore.claimShard(shardId, nodeId, leaseTtl);
        if (state == null) {
            ShardState current = executionStore.getShardState(shardId);
            if (current != null && nodeId.equals(current.ownerId())) {
                ownedShards.put(shardId, current.rangeId());
                return current.rangeId();
            }
            throw new HistoryException(
                    Code.OWNER_MISMATCH, "Shard is owned by another node: " + shardId);
        }
        ownedShards.put(shardId, state.rangeId());
        return state.rangeId();
    }

    void release(int shardId) {
        ownedShards.remove(shardId);
    }

    void renewOwned() {
        Map<Integer, Long> snapshot = Map.copyOf(ownedShards);
        if (snapshot.isEmpty()) {
            return;
        }
        List<ShardLease> leases =
                snapshot.entrySet().stream()
                        .map(entry -> new ShardLease(entry.getKey(), entry.getValue()))
                        .toList();
        try {
            int renewed = executionStore.renewShards(nodeId, leases, leaseTtl);
            if (renewed < leases.size()) {
                for (ShardLease lease : leases) {
                    ShardState state = executionStore.getShardState(lease.shardId());
                    if (state == null
                            || !nodeId.equals(state.ownerId())
                            || state.rangeId() != lease.rangeId()) {
                        ownedShards.remove(lease.shardId());
                    }
                }
            }
        } catch (RuntimeException e) {
            log.warn("Shard lease renewal failed", e);
        }
    }

    /**
     * Claims expired or unowned shards up to the per-pass limit and the node capacity. Used by the
     * failure take-over loop and the rebalance coordinator's target nodes.
     */
    int claimExpired(java.util.List<ShardState> states, java.time.Instant now, int maxClaims) {
        if (states == null || states.isEmpty() || maxClaims < 1) {
            return 0;
        }
        int claimed = 0;
        for (ShardState state : states) {
            if (claimed >= maxClaims) {
                break;
            }
            if (ownedShards.containsKey(state.shardId())) {
                continue;
            }
            boolean free = state.ownerId() == null;
            boolean expired =
                    state.leaseExpiresAt() != null && !state.leaseExpiresAt().isAfter(now);
            if (!free && !expired) {
                continue;
            }
            if (maxOwnedShards > 0 && ownedShards.size() >= maxOwnedShards) {
                break;
            }
            try {
                ShardState claimedState =
                        executionStore.claimShard(state.shardId(), nodeId, leaseTtl);
                if (claimedState != null) {
                    ownedShards.put(state.shardId(), claimedState.rangeId());
                    claimed++;
                }
            } catch (RuntimeException e) {
                log.warn("Failed to claim shard {} during take-over", state.shardId(), e);
            }
        }
        return claimed;
    }

    void releaseAll() {
        Map<Integer, Long> snapshot = Map.copyOf(ownedShards);
        for (Map.Entry<Integer, Long> entry : snapshot.entrySet()) {
            try {
                executionStore.releaseShard(entry.getKey(), nodeId, entry.getValue());
            } catch (RuntimeException e) {
                log.warn("Failed to release shard {} during drain", entry.getKey(), e);
            }
            ownedShards.remove(entry.getKey(), entry.getValue());
        }
    }

    int capacity() {
        return maxOwnedShards;
    }

    private void requireCapacity() {
        if (maxOwnedShards > 0 && ownedShards.size() >= maxOwnedShards) {
            throw new HistoryException(
                    Code.RESOURCE_EXHAUSTED,
                    "History node shard capacity reached: "
                            + ownedShards.size()
                            + "/"
                            + maxOwnedShards);
        }
    }

    Map<Integer, Long> ownedShards() {
        return Map.copyOf(ownedShards);
    }

    String nodeId() {
        return nodeId;
    }
}
