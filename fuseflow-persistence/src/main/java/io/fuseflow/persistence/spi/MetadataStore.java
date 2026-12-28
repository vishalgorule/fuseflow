package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.ApiKeyRecord;
import io.fuseflow.persistence.spi.model.ArchiveIndexRecord;
import io.fuseflow.persistence.spi.model.DashboardUser;
import io.fuseflow.persistence.spi.model.RefreshTokenRecord;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.Schedule;
import io.fuseflow.persistence.spi.model.ScheduleRun;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Cluster metadata: namespaces, search attributes, node membership, task queue metadata, and
 * request id records.
 */
public interface MetadataStore {

    Namespace createNamespace(Namespace namespace);

    Namespace getNamespace(UUID namespaceId);

    Namespace getNamespaceByName(String name);

    /**
     * Conditional update by version. Fails with {@link StoreException.Conflict} if the current
     * version differs from {@code expectedVersion}.
     */
    Namespace updateNamespace(Namespace namespace, long expectedVersion);

    void deleteNamespace(UUID namespaceId);

    List<Namespace> listNamespaces();

    SearchAttribute registerSearchAttribute(SearchAttribute attribute);

    List<SearchAttribute> listSearchAttributes();

    void removeSearchAttribute(String name);

    void upsertNode(ServiceNode node);

    List<ServiceNode> listLiveNodes(Instant heartbeatAfter);

    void deleteNode(String nodeId);

    TaskQueueMetadata getTaskQueue(UUID namespaceId, String name);

    /**
     * Creates the task queue row with defaults if absent. Used for lazy creation on first use.
     */
    TaskQueueMetadata getOrCreateTaskQueue(UUID namespaceId, String name, Instant now);

    /**
     * Creates the task queue row with the given partition count if absent. The partition count is
     * immutable after creation.
     */
    default TaskQueueMetadata getOrCreateTaskQueue(
            UUID namespaceId, String name, int partitionCount, Instant now) {
        return getOrCreateTaskQueue(namespaceId, name, now);
    }

    TaskQueueMetadata upsertTaskQueue(TaskQueueMetadata metadata);

    List<TaskQueueMetadata> listTaskQueues(UUID namespaceId);

    /**
     * Returns the request ID record, or null when it does not exist. Records have no TTL and live
     * until the run is deleted at retention.
     */
    RequestIdRecord getRequestIdRecord(UUID namespaceId, String workflowId, String requestId);

    /**
     * Inserts the record if absent. Idempotent: an existing record is kept.
     */
    void putRequestIdRecord(RequestIdRecord record);

    /**
     * Returns the cluster shard topology metadata, or null when the cluster is not initialized yet.
     */
    ClusterMetadata getClusterMetadata();

    /**
     * Creates the cluster metadata, initial shard groups, and shard placement rows in one
     * transaction when no cluster metadata exists yet. Idempotent: an existing cluster is returned
     * unchanged.
     */
    ClusterMetadata createClusterIfAbsent(
            ClusterMetadata metadata, List<ShardGroup> groups, List<ShardPlacement> placements);

    List<ShardGroup> listShardGroups();

    List<ShardPlacement> listShardPlacements();

    ShardPlacement getShardPlacement(int shardId);

    /**
     * Inserts a new shard group and raises {@code ring_version} in one transaction. Fails with
     * {@link StoreException.AlreadyExists} when the group id exists and with
     * {@link StoreException.Conflict} when the expected ring version differs.
     */
    ClusterMetadata addShardGroup(ShardGroup group, long expectedRingVersion);

    /**
     * Atomically stores a placement plan: updates every placement row in {@code placements} and
     * inserts the new moves in {@code moves}. Existing non-terminal moves are kept.
     */
    ClusterMetadata applyShardPlan(
            long ringVersion,
            List<ShardPlacement> placements,
            List<ShardMove> moves);

    List<ShardMove> listShardMoves();

    ShardMove getShardMove(UUID moveId);

    /**
     * Moves a shard placement to the target group in ACTIVE state at the new version. Returns the
     * updated placement.
     */
    ShardPlacement flipShardPlacement(
            int shardId, String groupId, long version, Instant updatedAt);

    /**
     * Updates one move row when its current state equals {@code expectedState}. Returns false when
     * another worker already advanced or retried the move.
     */
    boolean updateShardMove(
            UUID moveId,
            ShardMove.State expectedState,
            ShardMove.State newState,
            Instant updatedAt,
            Instant finishedAt,
            String error,
            int attempt);

    /**
     * Starts a planned move by changing its state from {@code PLANNED} to {@code FENCING}.
     */
    ShardMove startShardMove(UUID moveId, Instant now);

    /**
     * Resets one failed move to FENCING so the move worker resumes it.
     */
    ShardMove retryShardMove(UUID moveId, Instant now);

    Schedule createSchedule(Schedule schedule);

    Schedule getSchedule(UUID namespaceId, String scheduleId);

    /**
     * Conditional update by version. Fails with {@link StoreException.Conflict} on mismatch.
     */
    Schedule updateSchedule(Schedule schedule, long expectedVersion);

    /**
     * Updates only the firing state fields without changing the definition version.
     */
    void updateScheduleState(
            UUID namespaceId,
            String scheduleId,
            boolean paused,
            Instant lastFireTime,
            Instant nextFireTime);

    void deleteSchedule(UUID namespaceId, String scheduleId);

    List<Schedule> listSchedules(UUID namespaceId);

    int countSchedules(UUID namespaceId);

    /**
     * Idempotent by (namespace, schedule, fireKey). An existing run record is kept.
     */
    void addScheduleRun(ScheduleRun run);

    List<ScheduleRun> listScheduleRuns(UUID namespaceId, String scheduleId, int limit);

    ScheduleRun getScheduleRun(UUID namespaceId, String scheduleId, String fireKey);

    void deleteScheduleRuns(UUID namespaceId, String scheduleId);

    void putArchiveIndex(ArchiveIndexRecord record);

    ArchiveIndexRecord getArchiveIndex(UUID namespaceId, String workflowId, UUID runId);

    ArchiveIndexRecord getLatestArchiveIndex(UUID namespaceId, String workflowId);

    void deleteTaskQueues(UUID namespaceId);

    DashboardUser createUser(DashboardUser user);

    DashboardUser getUserByUsername(String username);

    DashboardUser getUserById(UUID userId);

    List<DashboardUser> listUsers();

    DashboardUser updateUser(DashboardUser user);

    void createRefreshToken(RefreshTokenRecord token);

    RefreshTokenRecord getRefreshToken(String tokenHash);

    void revokeRefreshToken(String tokenHash, Instant revokedAt);

    ApiKeyRecord createApiKey(ApiKeyRecord apiKey);

    ApiKeyRecord getApiKeyByHash(String keyHash);

    List<ApiKeyRecord> listApiKeys();

    void revokeApiKey(UUID keyId, Instant revokedAt);
}
