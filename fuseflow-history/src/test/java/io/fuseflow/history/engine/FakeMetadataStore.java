package io.fuseflow.history.engine;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.ArchiveIndexRecord;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Namespace.NamespaceStatus;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Minimal metadata store fake that only serves namespaces for history engine tests.
 */
final class FakeMetadataStore implements MetadataStore {

    private final Map<UUID, Namespace> namespaces = new LinkedHashMap<>();
    private final Map<String, SearchAttribute> searchAttributes = new LinkedHashMap<>();
    private final Map<String, Schedule> schedules = new LinkedHashMap<>();
    private final Map<String, List<ScheduleRun>> scheduleRuns = new LinkedHashMap<>();
    private final Map<String, ArchiveIndexRecord> archiveIndex = new LinkedHashMap<>();

    void registerNamespace(UUID namespaceId, String name) {
        namespaces.put(
                namespaceId,
                Namespace.builder()
                        .namespaceId(namespaceId)
                        .name(name)
                        .status(NamespaceStatus.REGISTERED)
                        .retentionDays(30)
                        .build());
    }

    @Override
    public Namespace getNamespace(UUID namespaceId) {
        return namespaces.get(namespaceId);
    }

    @Override
    public Namespace getNamespaceByName(String name) {
        return namespaces.values().stream()
                .filter(namespace -> namespace.name().equals(name))
                .findFirst()
                .orElse(null);
    }

    @Override
    public Namespace createNamespace(Namespace namespace) {
        namespaces.put(namespace.namespaceId(), namespace);
        return namespace;
    }

    @Override
    public Namespace updateNamespace(Namespace namespace, long expectedVersion) {
        namespaces.put(namespace.namespaceId(), namespace);
        return namespace;
    }

    @Override
    public void deleteNamespace(UUID namespaceId) {
        namespaces.remove(namespaceId);
    }

    @Override
    public List<Namespace> listNamespaces() {
        return List.copyOf(namespaces.values());
    }

    @Override
    public SearchAttribute registerSearchAttribute(SearchAttribute attribute) {
        searchAttributes.put(attribute.name(), attribute);
        return attribute;
    }

    @Override
    public List<SearchAttribute> listSearchAttributes() {
        return List.copyOf(searchAttributes.values());
    }

    @Override
    public void removeSearchAttribute(String name) {
        searchAttributes.remove(name);
    }

    @Override
    public void upsertNode(ServiceNode node) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<ServiceNode> listLiveNodes(Instant heartbeatAfter) {
        return List.of();
    }

    @Override
    public void deleteNode(String nodeId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public TaskQueueMetadata getTaskQueue(UUID namespaceId, String name) {
        return null;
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
        return List.of();
    }

    @Override
    public RequestIdRecord getRequestIdRecord(
            UUID namespaceId, String workflowId, String requestId) {
        return null;
    }

    @Override
    public void putRequestIdRecord(RequestIdRecord record) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        return null;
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
        return List.of();
    }

    @Override
    public ShardPlacement getShardPlacement(int shardId) {
        return null;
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
    public ShardMove getShardMove(java.util.UUID moveId) {
        return null;
    }

    @Override
    public ShardPlacement flipShardPlacement(
            int shardId, String groupId, long version, java.time.Instant updatedAt) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean updateShardMove(
            java.util.UUID moveId,
            ShardMove.State expectedState,
            ShardMove.State newState,
            java.time.Instant updatedAt,
            java.time.Instant finishedAt,
            String error,
            int attempt) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ShardMove startShardMove(java.util.UUID moveId, java.time.Instant now) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ShardMove retryShardMove(java.util.UUID moveId, java.time.Instant now) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Schedule createSchedule(Schedule schedule) {
        String key = schedule.namespaceId() + "/" + schedule.scheduleId();
        if (schedules.containsKey(key)) {
            throw new io.fuseflow.persistence.spi.StoreException.AlreadyExists(
                    "Schedule already exists: " + schedule.scheduleId());
        }
        schedules.put(key, schedule);
        return schedule;
    }

    @Override
    public Schedule getSchedule(UUID namespaceId, String scheduleId) {
        return schedules.get(namespaceId + "/" + scheduleId);
    }

    @Override
    public Schedule updateSchedule(Schedule schedule, long expectedVersion) {
        String key = schedule.namespaceId() + "/" + schedule.scheduleId();
        Schedule current = schedules.get(key);
        if (current == null) {
            throw new io.fuseflow.persistence.spi.StoreException.NotFound(
                    "Schedule not found: " + schedule.scheduleId());
        }
        if (current.version() != expectedVersion) {
            throw new io.fuseflow.persistence.spi.StoreException.Conflict("Schedule version mismatch");
        }
        Schedule updated =
                Schedule.builder()
                        .namespaceId(schedule.namespaceId())
                        .scheduleId(schedule.scheduleId())
                        .specJson(schedule.specJson())
                        .actionJson(schedule.actionJson())
                        .overlapPolicy(schedule.overlapPolicy())
                        .catchUpWindowMs(schedule.catchUpWindowMs())
                        .jitterMs(schedule.jitterMs())
                        .paused(schedule.paused())
                        .nextFireTime(schedule.nextFireTime())
                        .lastFireTime(schedule.lastFireTime())
                        .version(current.version() + 1)
                        .createdAt(current.createdAt())
                        .updatedAt(schedule.updatedAt())
                        .build();
        schedules.put(key, updated);
        return updated;
    }

    @Override
    public void updateScheduleState(
            UUID namespaceId,
            String scheduleId,
            boolean paused,
            Instant lastFireTime,
            Instant nextFireTime) {
        String key = namespaceId + "/" + scheduleId;
        Schedule current = schedules.get(key);
        if (current == null) {
            return;
        }
        schedules.put(
                key,
                Schedule.builder()
                        .namespaceId(current.namespaceId())
                        .scheduleId(current.scheduleId())
                        .specJson(current.specJson())
                        .actionJson(current.actionJson())
                        .overlapPolicy(current.overlapPolicy())
                        .catchUpWindowMs(current.catchUpWindowMs())
                        .jitterMs(current.jitterMs())
                        .paused(paused)
                        .nextFireTime(nextFireTime)
                        .lastFireTime(lastFireTime == null ? current.lastFireTime() : lastFireTime)
                        .version(current.version())
                        .createdAt(current.createdAt())
                        .updatedAt(Instant.now())
                        .build());
    }

    @Override
    public void deleteSchedule(UUID namespaceId, String scheduleId) {
        schedules.remove(namespaceId + "/" + scheduleId);
    }

    @Override
    public List<Schedule> listSchedules(UUID namespaceId) {
        return schedules.values().stream()
                .filter(schedule -> schedule.namespaceId().equals(namespaceId))
                .toList();
    }

    @Override
    public int countSchedules(UUID namespaceId) {
        return listSchedules(namespaceId).size();
    }

    @Override
    public void addScheduleRun(ScheduleRun run) {
        String key = run.namespaceId() + "/" + run.scheduleId();
        List<ScheduleRun> runs = scheduleRuns.computeIfAbsent(key, ignored -> new java.util.ArrayList<>());
        boolean exists =
                runs.stream().anyMatch(existing -> existing.fireKey().equals(run.fireKey()));
        if (!exists) {
            runs.add(run);
        }
    }

    @Override
    public List<ScheduleRun> listScheduleRuns(UUID namespaceId, String scheduleId, int limit) {
        List<ScheduleRun> runs =
                new java.util.ArrayList<>(
                        scheduleRuns.getOrDefault(
                                namespaceId + "/" + scheduleId, List.of()));
        java.util.Collections.reverse(runs);
        return runs.stream().limit(Math.max(1, limit)).toList();
    }

    @Override
    public ScheduleRun getScheduleRun(UUID namespaceId, String scheduleId, String fireKey) {
        List<ScheduleRun> runs = scheduleRuns.get(namespaceId + "/" + scheduleId);
        if (runs == null) {
            return null;
        }
        return runs.stream().filter(run -> run.fireKey().equals(fireKey)).findFirst().orElse(null);
    }

    @Override
    public void deleteScheduleRuns(UUID namespaceId, String scheduleId) {
        scheduleRuns.remove(namespaceId + "/" + scheduleId);
    }

    @Override
    public void putArchiveIndex(ArchiveIndexRecord record) {
        archiveIndex.put(
                record.namespaceId() + "/" + record.workflowId() + "/" + record.runId(), record);
    }

    @Override
    public ArchiveIndexRecord getArchiveIndex(UUID namespaceId, String workflowId, UUID runId) {
        return archiveIndex.get(namespaceId + "/" + workflowId + "/" + runId);
    }

    @Override
    public ArchiveIndexRecord getLatestArchiveIndex(UUID namespaceId, String workflowId) {
        ArchiveIndexRecord latest = null;
        for (ArchiveIndexRecord record : archiveIndex.values()) {
            if (record.namespaceId().equals(namespaceId)
                    && record.workflowId().equals(workflowId)
                    && (latest == null || record.archivedAt().isAfter(latest.archivedAt()))) {
                latest = record;
            }
        }
        return latest;
    }

    @Override
    public void deleteTaskQueues(UUID namespaceId) {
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
