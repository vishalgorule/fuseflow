package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Metadata store stub that serves only cluster metadata and shard placement.
 */
final class StubMetadataStore implements MetadataStore {

    ClusterMetadata metadata;
    final Map<Integer, ShardPlacement> placements = new LinkedHashMap<>();
    int metadataReads;
    int placementReads;

    void putPlacement(ShardPlacement placement) {
        placements.put(placement.shardId(), placement);
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        metadataReads++;
        return metadata;
    }

    @Override
    public ClusterMetadata createClusterIfAbsent(
            ClusterMetadata metadata, List<ShardGroup> groups, List<ShardPlacement> placements) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<ShardGroup> listShardGroups() {
        return List.of();
    }

    @Override
    public List<ShardPlacement> listShardPlacements() {
        placementReads++;
        return List.copyOf(placements.values());
    }

    @Override
    public ShardPlacement getShardPlacement(int shardId) {
        return placements.get(shardId);
    }

    @Override
    public ClusterMetadata addShardGroup(ShardGroup group, long expectedRingVersion) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ClusterMetadata applyShardPlan(
            long ringVersion, List<ShardPlacement> placements, List<ShardMove> moves) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<ShardMove> listShardMoves() {
        return List.of();
    }

    @Override
    public ShardMove getShardMove(UUID moveId) {
        return null;
    }

    @Override
    public ShardPlacement flipShardPlacement(
            int shardId, String groupId, long version, Instant updatedAt) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean updateShardMove(
            UUID moveId,
            ShardMove.State expectedState,
            ShardMove.State newState,
            Instant updatedAt,
            Instant finishedAt,
            String error,
            int attempt) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ShardMove startShardMove(UUID moveId, Instant now) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ShardMove retryShardMove(UUID moveId, Instant now) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Namespace createNamespace(Namespace namespace) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Namespace getNamespace(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Namespace getNamespaceByName(String name) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Namespace updateNamespace(Namespace namespace, long expectedVersion) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void deleteNamespace(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<Namespace> listNamespaces() {
        throw new UnsupportedOperationException();
    }

    @Override
    public SearchAttribute registerSearchAttribute(SearchAttribute attribute) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<SearchAttribute> listSearchAttributes() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void removeSearchAttribute(String name) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void upsertNode(ServiceNode node) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<ServiceNode> listLiveNodes(Instant heartbeatAfter) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void deleteNode(String nodeId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public TaskQueueMetadata getTaskQueue(UUID namespaceId, String name) {
        throw new UnsupportedOperationException();
    }

    @Override
    public TaskQueueMetadata getOrCreateTaskQueue(UUID namespaceId, String name, Instant now) {
        throw new UnsupportedOperationException();
    }

    @Override
    public TaskQueueMetadata upsertTaskQueue(TaskQueueMetadata metadata) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<TaskQueueMetadata> listTaskQueues(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public RequestIdRecord getRequestIdRecord(
            UUID namespaceId, String workflowId, String requestId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void putRequestIdRecord(RequestIdRecord record) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.Schedule createSchedule(
            io.fuseflow.persistence.spi.model.Schedule schedule) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.Schedule getSchedule(
            UUID namespaceId, String scheduleId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.Schedule updateSchedule(
            io.fuseflow.persistence.spi.model.Schedule schedule, long expectedVersion) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void updateScheduleState(
            UUID namespaceId,
            String scheduleId,
            boolean paused,
            Instant lastFireTime,
            Instant nextFireTime) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void deleteSchedule(UUID namespaceId, String scheduleId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<io.fuseflow.persistence.spi.model.Schedule> listSchedules(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int countSchedules(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void addScheduleRun(io.fuseflow.persistence.spi.model.ScheduleRun run) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<io.fuseflow.persistence.spi.model.ScheduleRun> listScheduleRuns(
            UUID namespaceId, String scheduleId, int limit) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.ScheduleRun getScheduleRun(
            UUID namespaceId, String scheduleId, String fireKey) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void deleteScheduleRuns(UUID namespaceId, String scheduleId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void putArchiveIndex(io.fuseflow.persistence.spi.model.ArchiveIndexRecord record) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.ArchiveIndexRecord getArchiveIndex(
            UUID namespaceId, String workflowId, UUID runId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.ArchiveIndexRecord getLatestArchiveIndex(
            java.util.UUID namespaceId, String workflowId) {
        return null;
    }

    @Override
    public void deleteTaskQueues(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.DashboardUser createUser(
            io.fuseflow.persistence.spi.model.DashboardUser user) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.DashboardUser getUserByUsername(String username) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.DashboardUser getUserById(UUID userId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<io.fuseflow.persistence.spi.model.DashboardUser> listUsers() {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.DashboardUser updateUser(
            io.fuseflow.persistence.spi.model.DashboardUser user) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void createRefreshToken(io.fuseflow.persistence.spi.model.RefreshTokenRecord token) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.RefreshTokenRecord getRefreshToken(String tokenHash) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void revokeRefreshToken(String tokenHash, Instant revokedAt) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.ApiKeyRecord createApiKey(
            io.fuseflow.persistence.spi.model.ApiKeyRecord apiKey) {
        throw new UnsupportedOperationException();
    }

    @Override
    public io.fuseflow.persistence.spi.model.ApiKeyRecord getApiKeyByHash(String keyHash) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<io.fuseflow.persistence.spi.model.ApiKeyRecord> listApiKeys() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void revokeApiKey(UUID keyId, Instant revokedAt) {
        throw new UnsupportedOperationException();
    }
}
