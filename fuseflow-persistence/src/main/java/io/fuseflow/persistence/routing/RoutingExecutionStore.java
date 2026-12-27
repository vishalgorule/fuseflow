package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ExecutionUpdateResult;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Execution storage router. Each shard-scoped call goes to the shard group in
 * {@code shard_placement}. A shard in {@code MOVING} state cannot be claimed, and its other calls
 * fail as fenced until the move flips it back to {@code ACTIVE}.
 */
public final class RoutingExecutionStore implements ExecutionStore {

    private final PlacementCache placements;
    private final Map<String, ExecutionStore> groupStores;

    public RoutingExecutionStore(
            PlacementCache placements, Map<String, ExecutionStore> groupStores) {
        if (placements == null) {
            throw new IllegalArgumentException("placements is required");
        }
        if (groupStores == null || groupStores.isEmpty()) {
            throw new IllegalArgumentException("At least one execution group store is required");
        }
        this.placements = placements;
        this.groupStores = Map.copyOf(groupStores);
    }

    private ExecutionStore storeFor(int shardId) {
        ShardPlacement placement = placements.placementFor(shardId);
        requireActive(placement);
        return storeForGroup(placement.groupId());
    }

    private ExecutionStore storeForGroup(String groupId) {
        ExecutionStore store = groupStores.get(groupId);
        if (store == null) {
            throw new IllegalStateException("No execution store configured for group: " + groupId);
        }
        return store;
    }

    private static void requireActive(ShardPlacement placement) {
        if (placement.status() == ShardPlacement.Status.MOVING) {
            throw new StoreException.Fenced("Shard is moving: " + placement.shardId());
        }
    }

    @Override
    public ShardState getShardState(int shardId) {
        return storeFor(shardId).getShardState(shardId);
    }

    @Override
    public ShardState claimShard(int shardId, String ownerId, Duration ttl) {
        ShardPlacement placement = placements.placementFor(shardId);
        if (placement.status() == ShardPlacement.Status.MOVING) {
            return null;
        }
        return storeForGroup(placement.groupId()).claimShard(shardId, ownerId, ttl);
    }

    @Override
    public int renewShards(String ownerId, List<ShardLease> leases, Duration ttl) {
        Map<String, List<ShardLease>> leasesByGroup = new HashMap<>();
        for (ShardLease lease : leases) {
            ShardPlacement placement = placements.placementFor(lease.shardId());
            if (placement.status() == ShardPlacement.Status.MOVING) {
                continue;
            }
            leasesByGroup
                    .computeIfAbsent(placement.groupId(), group -> new ArrayList<>())
                    .add(lease);
        }
        int renewed = 0;
        for (Map.Entry<String, List<ShardLease>> entry : leasesByGroup.entrySet()) {
            renewed += storeForGroup(entry.getKey()).renewShards(ownerId, entry.getValue(), ttl);
        }
        return renewed;
    }

    @Override
    public boolean releaseShard(int shardId, String ownerId, long rangeId) {
        return storeFor(shardId).releaseShard(shardId, ownerId, rangeId);
    }

    @Override
    public List<ShardState> listShardStates() {
        Map<Integer, ShardState> states = new HashMap<>();
        for (ExecutionStore store : groupStores.values()) {
            for (ShardState state : store.listShardStates()) {
                states.put(state.shardId(), state);
            }
        }
        List<ShardState> result = new ArrayList<>(states.values());
        result.sort(java.util.Comparator.comparingInt(ShardState::shardId));
        return result;
    }

    @Override
    public CurrentExecution getCurrentExecution(int shardId, UUID namespaceId, String workflowId) {
        return storeFor(shardId).getCurrentExecution(shardId, namespaceId, workflowId);
    }

    @Override
    public ExecutionLoad loadExecution(
            int shardId, UUID namespaceId, String workflowId, UUID runId) {
        return storeFor(shardId).loadExecution(shardId, namespaceId, workflowId, runId);
    }

    @Override
    public CreateExecutionResult createExecution(CreateExecutionRequest request) {
        return storeFor(request.shardId()).createExecution(request);
    }

    @Override
    public ExecutionUpdateResult updateExecution(ExecutionUpdateRequest request) {
        return storeFor(request.shardId()).updateExecution(request);
    }

    @Override
    public List<HistoryEvent> getHistory(
            int shardId,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            long toEventId,
            int maxBytes) {
        return storeFor(shardId)
                .getHistory(shardId, namespaceId, workflowId, runId, fromEventId, toEventId, maxBytes);
    }

    @Override
    public List<ShardTask> appendShardTasks(int shardId, List<ShardTask> tasks) {
        return storeFor(shardId).appendShardTasks(shardId, tasks);
    }

    @Override
    public List<ShardTask> pollShardTasks(
            int shardId, Set<ShardTaskKind> kinds, Instant now, int limit) {
        return storeFor(shardId).pollShardTasks(shardId, kinds, now, limit);
    }

    @Override
    public void completeShardTask(int shardId, long taskId, Instant retryAt) {
        storeFor(shardId).completeShardTask(shardId, taskId, retryAt);
    }

    @Override
    public void failShardTask(int shardId, long taskId) {
        storeFor(shardId).failShardTask(shardId, taskId);
    }

    @Override
    public int deleteExecutionData(
            int shardId, UUID namespaceId, String workflowId, UUID runId, Long upToEventId) {
        return storeFor(shardId)
                .deleteExecutionData(shardId, namespaceId, workflowId, runId, upToEventId);
    }
}
