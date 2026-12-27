package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ExecutionUpdateResult;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Execution store fake that records routed calls.
 */
final class RecordingExecutionStore implements ExecutionStore {

    final String groupId;
    final List<String> calls = new ArrayList<>();
    final List<ShardLease> renewedLeases = new ArrayList<>();

    RecordingExecutionStore(String groupId) {
        this.groupId = groupId;
    }

    @Override
    public ShardState getShardState(int shardId) {
        calls.add("getShardState:" + shardId);
        return null;
    }

    @Override
    public ShardState claimShard(int shardId, String ownerId, Duration ttl) {
        calls.add("claimShard:" + shardId);
        Instant now = Instant.now();
        return new ShardState(shardId, 1L, ownerId, now.plus(ttl), now);
    }

    @Override
    public int renewShards(String ownerId, List<ShardLease> leases, Duration ttl) {
        calls.add("renewShards:" + leases.size());
        renewedLeases.addAll(leases);
        return leases.size();
    }

    @Override
    public boolean releaseShard(int shardId, String ownerId, long rangeId) {
        calls.add("releaseShard:" + shardId);
        return true;
    }

    @Override
    public List<ShardState> listShardStates() {
        calls.add("listShardStates");
        return List.of();
    }

    @Override
    public CurrentExecution getCurrentExecution(int shardId, UUID namespaceId, String workflowId) {
        calls.add("getCurrentExecution:" + shardId);
        return null;
    }

    @Override
    public ExecutionLoad loadExecution(
            int shardId, UUID namespaceId, String workflowId, UUID runId) {
        calls.add("loadExecution:" + shardId);
        return null;
    }

    @Override
    public CreateExecutionResult createExecution(CreateExecutionRequest request) {
        calls.add("createExecution:" + request.shardId());
        return null;
    }

    @Override
    public ExecutionUpdateResult updateExecution(ExecutionUpdateRequest request) {
        calls.add("updateExecution:" + request.shardId());
        return null;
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
        calls.add("getHistory:" + shardId);
        return List.of();
    }

    @Override
    public List<ShardTask> appendShardTasks(int shardId, List<ShardTask> tasks) {
        calls.add("appendShardTasks:" + shardId);
        return List.of();
    }

    @Override
    public List<ShardTask> pollShardTasks(
            int shardId, Set<ShardTaskKind> kinds, Instant now, int limit) {
        calls.add("pollShardTasks:" + shardId);
        return List.of();
    }

    @Override
    public void completeShardTask(int shardId, long taskId, Instant retryAt) {
        calls.add("completeShardTask:" + shardId + ":" + taskId);
    }

    @Override
    public void failShardTask(int shardId, long taskId) {
        calls.add("failShardTask:" + shardId + ":" + taskId);
    }

    @Override
    public int deleteExecutionData(
            int shardId, UUID namespaceId, String workflowId, UUID runId, Long upToEventId) {
        calls.add("deleteExecutionData:" + shardId);
        return 0;
    }
}
