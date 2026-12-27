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
    private final Map<Integer, Long> ownedShards = new ConcurrentHashMap<>();

    ShardOwnership(ExecutionStore executionStore, String nodeId, Duration leaseTtl) {
        this.executionStore = executionStore;
        this.nodeId = nodeId;
        this.leaseTtl = leaseTtl;
    }

    long ensureOwned(int shardId) {
        Long owned = ownedShards.get(shardId);
        if (owned != null) {
            return owned;
        }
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

    Map<Integer, Long> ownedShards() {
        return Map.copyOf(ownedShards);
    }

    String nodeId() {
        return nodeId;
    }
}
