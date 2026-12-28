package io.fuseflow.persistence.postgres;

import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ApiKeyRecord;
import io.fuseflow.persistence.spi.model.ArchiveIndexRecord;
import io.fuseflow.persistence.spi.model.DashboardUser;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.RefreshTokenRecord;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.Schedule;
import io.fuseflow.persistence.spi.model.ScheduleRun;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ServiceNode.NodeRole;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static io.fuseflow.persistence.postgres.PostgresSupport.instant;
import static io.fuseflow.persistence.postgres.PostgresSupport.ts;
import static io.fuseflow.persistence.postgres.PostgresSupport.uuid;

/**
 * Postgres implementation of {@link MetadataStore}.
 */
public final class PostgresMetadataStore implements MetadataStore {

    public static final String DEFAULT_SCHEMA = "metadata";

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final String schema;

    public PostgresMetadataStore(DataSource dataSource) {
        this(dataSource, DEFAULT_SCHEMA);
    }

    public PostgresMetadataStore(DataSource dataSource, String schema) {
        this.schema = PostgresSupport.schema(schema);
        this.jdbc = PostgresSupport.jdbcClient(dataSource);
        this.tx = PostgresSupport.transactionTemplate(dataSource);
    }

    private static Namespace mapNamespace(ResultSet rs) throws SQLException {
        return Namespace.builder()
                .namespaceId(uuid(rs, "namespace_id"))
                .name(rs.getString("name"))
                .status(Namespace.NamespaceStatus.valueOf(rs.getString("status")))
                .description(rs.getString("description"))
                .ownerEmail(rs.getString("owner_email"))
                .retentionDays(rs.getInt("retention_days"))
                .apiRateLimitRps(rs.getInt("api_rate_limit_rps"))
                .taskQueueRateLimitOps(rs.getInt("task_queue_rate_limit_ops"))
                .historyArchival(rs.getBoolean("history_archival"))
                .visibilityArchival(rs.getBoolean("visibility_archival"))
                .archivalUri(rs.getString("archival_uri"))
                .replicationConfigJson(rs.getString("replication_config"))
                .version(rs.getLong("version"))
                .createdAt(instant(rs, "created_at"))
                .updatedAt(instant(rs, "updated_at"))
                .build();
    }

    private static TaskQueueMetadata mapQueue(ResultSet rs) throws SQLException {
        int rateLimit = rs.getInt("rate_limit_ops_per_sec");
        Integer rateLimitValue = rs.wasNull() ? null : rateLimit;
        return TaskQueueMetadata.builder()
                .namespaceId(uuid(rs, "namespace_id"))
                .name(rs.getString("name"))
                .partitionCount(rs.getInt("partition_count"))
                .rateLimitOpsPerSec(rateLimitValue)
                .versioningJson(rs.getString("versioning"))
                .createdAt(instant(rs, "created_at"))
                .lastUsedAt(instant(rs, "last_used_at"))
                .build();
    }

    @Override
    public Namespace createNamespace(Namespace namespace) {
        return tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".namespaces (namespace_id, name, status, description, owner_email,"
                                    + " retention_days, api_rate_limit_rps, task_queue_rate_limit_ops,"
                                    + " history_archival, visibility_archival, archival_uri, replication_config,"
                                    + " version, created_at, updated_at)"
                                    + " VALUES (:namespaceId, :name, :status, :description, :ownerEmail,"
                                    + " :retentionDays, :apiRateLimitRps, :taskQueueRateLimitOps,"
                                    + " :historyArchival, :visibilityArchival, :archivalUri,"
                                    + " CAST(:replicationConfig AS jsonb), :version, :createdAt, :updatedAt)";
                    try {
                        jdbc.sql(sql)
                                .param("namespaceId", namespace.namespaceId())
                                .param("name", namespace.name())
                                .param("status", namespace.status().name())
                                .param("description", namespace.description())
                                .param("ownerEmail", namespace.ownerEmail())
                                .param("retentionDays", namespace.retentionDays())
                                .param("apiRateLimitRps", namespace.apiRateLimitRps())
                                .param("taskQueueRateLimitOps", namespace.taskQueueRateLimitOps())
                                .param("historyArchival", namespace.historyArchival())
                                .param("visibilityArchival", namespace.visibilityArchival())
                                .param("archivalUri", namespace.archivalUri())
                                .param("replicationConfig", namespace.replicationConfigJson())
                                .param("version", 0L)
                                .param("createdAt", ts(namespace.createdAt()))
                                .param("updatedAt", ts(namespace.updatedAt()))
                                .update();
                    } catch (DataAccessException e) {
                        if (PostgresSupport.isUniqueViolation(e)) {
                            throw new StoreException.AlreadyExists(
                                    "Namespace name already exists: " + namespace.name());
                        }
                        throw e;
                    }
                    return findById(namespace.namespaceId());
                });
    }

    @Override
    public Namespace getNamespace(UUID namespaceId) {
        return tx.execute(status -> findById(namespaceId));
    }

    @Override
    public Namespace getNamespaceByName(String name) {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".namespaces WHERE name = :name")
                                .param("name", name)
                                .query((rs, rowNum) -> mapNamespace(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public Namespace updateNamespace(Namespace namespace, long expectedVersion) {
        return tx.execute(
                status -> {
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".namespaces SET status = :status, description = :description,"
                                    + " owner_email = :ownerEmail, retention_days = :retentionDays,"
                                    + " api_rate_limit_rps = :apiRateLimitRps,"
                                    + " task_queue_rate_limit_ops = :taskQueueRateLimitOps,"
                                    + " history_archival = :historyArchival,"
                                    + " visibility_archival = :visibilityArchival,"
                                    + " archival_uri = :archivalUri,"
                                    + " replication_config = CAST(:replicationConfig AS jsonb),"
                                    + " updated_at = :updatedAt, version = version + 1"
                                    + " WHERE namespace_id = :namespaceId AND version = :expectedVersion";
                    int updated =
                            jdbc.sql(sql)
                                    .param("status", namespace.status().name())
                                    .param("description", namespace.description())
                                    .param("ownerEmail", namespace.ownerEmail())
                                    .param("retentionDays", namespace.retentionDays())
                                    .param("apiRateLimitRps", namespace.apiRateLimitRps())
                                    .param("taskQueueRateLimitOps", namespace.taskQueueRateLimitOps())
                                    .param("historyArchival", namespace.historyArchival())
                                    .param("visibilityArchival", namespace.visibilityArchival())
                                    .param("archivalUri", namespace.archivalUri())
                                    .param("replicationConfig", namespace.replicationConfigJson())
                                    .param(
                                            "updatedAt",
                                            ts(namespace.updatedAt() == null ? Instant.now() : namespace.updatedAt()))
                                    .param("namespaceId", namespace.namespaceId())
                                    .param("expectedVersion", expectedVersion)
                                    .update();
                    if (updated == 0) {
                        Namespace current = findById(namespace.namespaceId());
                        if (current == null) {
                            throw new StoreException.NotFound("Namespace not found: " + namespace.namespaceId());
                        }
                        throw new StoreException.Conflict(
                                "Namespace version mismatch: expected " + expectedVersion);
                    }
                    return findById(namespace.namespaceId());
                });
    }

    @Override
    public void deleteNamespace(UUID namespaceId) {
        tx.execute(
                status -> {
                    int deleted =
                            jdbc.sql("DELETE FROM " + schema + ".namespaces WHERE namespace_id = :namespaceId")
                                    .param("namespaceId", namespaceId)
                                    .update();
                    if (deleted == 0) {
                        throw new StoreException.NotFound("Namespace not found: " + namespaceId);
                    }
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".task_queue_metadata WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".schedules WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".schedule_runs WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".archive_index WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    return null;
                });
    }

    @Override
    public List<Namespace> listNamespaces() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".namespaces ORDER BY name")
                                .query((rs, rowNum) -> mapNamespace(rs))
                                .list());
    }

    @Override
    public SearchAttribute registerSearchAttribute(SearchAttribute attribute) {
        return tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".search_attributes (name, type, created_at)"
                                    + " VALUES (:name, :type, :createdAt)";
                    try {
                        jdbc.sql(sql)
                                .param("name", attribute.name())
                                .param("type", attribute.type().wireName())
                                .param(
                                        "createdAt",
                                        ts(attribute.createdAt() == null ? Instant.now() : attribute.createdAt()))
                                .update();
                    } catch (DataAccessException e) {
                        if (PostgresSupport.isUniqueViolation(e)) {
                            throw new StoreException.AlreadyExists(
                                    "Search attribute already exists: " + attribute.name());
                        }
                        throw e;
                    }
                    return attribute;
                });
    }

    @Override
    public List<SearchAttribute> listSearchAttributes() {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT name, type, created_at FROM "
                                                + schema
                                                + ".search_attributes ORDER BY name")
                                .query(
                                        (rs, rowNum) ->
                                                new SearchAttribute(
                                                        rs.getString("name"),
                                                        SearchAttributeType.fromWire(rs.getString("type")),
                                                        instant(rs, "created_at")))
                                .list());
    }

    @Override
    public void removeSearchAttribute(String name) {
        tx.execute(
                status -> {
                    jdbc.sql("DELETE FROM " + schema + ".search_attributes WHERE name = :name")
                            .param("name", name)
                            .update();
                    return null;
                });
    }

    @Override
    public void upsertNode(ServiceNode node) {
        tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".service_nodes (node_id, role, address, heartbeat_at, metadata)"
                                    + " VALUES (:nodeId, :role, :address, :heartbeatAt, CAST(:metadata AS jsonb))"
                                    + " ON CONFLICT (node_id) DO UPDATE SET role = EXCLUDED.role,"
                                    + " address = EXCLUDED.address, heartbeat_at = EXCLUDED.heartbeat_at,"
                                    + " metadata = EXCLUDED.metadata";
                    jdbc.sql(sql)
                            .param("nodeId", node.nodeId())
                            .param("role", node.role().name())
                            .param("address", node.address())
                            .param("heartbeatAt", ts(node.heartbeatAt()))
                            .param("metadata", node.metadataJson())
                            .update();
                    return null;
                });
    }

    @Override
    public List<ServiceNode> listLiveNodes(Instant heartbeatAfter) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT node_id, role, address, heartbeat_at, metadata FROM "
                                                + schema
                                                + ".service_nodes WHERE heartbeat_at >= :heartbeatAfter"
                                                + " ORDER BY node_id")
                                .param("heartbeatAfter", ts(heartbeatAfter))
                                .query(
                                        (rs, rowNum) ->
                                                new ServiceNode(
                                                        rs.getString("node_id"),
                                                        NodeRole.valueOf(rs.getString("role")),
                                                        rs.getString("address"),
                                                        instant(rs, "heartbeat_at"),
                                                        rs.getString("metadata")))
                                .list());
    }

    @Override
    public void deleteNode(String nodeId) {
        tx.execute(
                status -> {
                    jdbc.sql("DELETE FROM " + schema + ".service_nodes WHERE node_id = :nodeId")
                            .param("nodeId", nodeId)
                            .update();
                    return null;
                });
    }

    @Override
    public TaskQueueMetadata getTaskQueue(UUID namespaceId, String name) {
        return tx.execute(status -> findQueue(namespaceId, name));
    }

    @Override
    public TaskQueueMetadata getOrCreateTaskQueue(UUID namespaceId, String name, Instant now) {
        return getOrCreateTaskQueue(namespaceId, name, 4, now);
    }

    @Override
    public TaskQueueMetadata getOrCreateTaskQueue(
            UUID namespaceId, String name, int partitionCount, Instant now) {
        if (partitionCount < 1 || partitionCount > 64) {
            throw new StoreException.InvalidArgument(
                    "partitionCount must be in range 1..64");
        }
        return tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".task_queue_metadata (namespace_id, name, partition_count,"
                                    + " rate_limit_ops_per_sec, versioning, created_at, last_used_at)"
                                    + " VALUES (:namespaceId, :name, :partitionCount, NULL, NULL,"
                                    + " :createdAt, :lastUsedAt)"
                                    + " ON CONFLICT (namespace_id, name) DO NOTHING";
                    jdbc.sql(sql)
                            .param("namespaceId", namespaceId)
                            .param("name", name)
                            .param("partitionCount", partitionCount)
                            .param("createdAt", ts(now))
                            .param("lastUsedAt", ts(now))
                            .update();
                    return findQueue(namespaceId, name);
                });
    }

    @Override
    public TaskQueueMetadata upsertTaskQueue(TaskQueueMetadata metadata) {
        return tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".task_queue_metadata (namespace_id, name, partition_count,"
                                    + " rate_limit_ops_per_sec, versioning, created_at, last_used_at)"
                                    + " VALUES (:namespaceId, :name, :partitionCount, :rateLimitOpsPerSec,"
                                    + " CAST(:versioning AS jsonb), :createdAt, :lastUsedAt)"
                                    + " ON CONFLICT (namespace_id, name) DO UPDATE SET"
                                    + " rate_limit_ops_per_sec = EXCLUDED.rate_limit_ops_per_sec,"
                                    + " versioning = EXCLUDED.versioning, last_used_at = EXCLUDED.last_used_at";
                    jdbc.sql(sql)
                            .param("namespaceId", metadata.namespaceId())
                            .param("name", metadata.name())
                            .param("partitionCount", metadata.partitionCount())
                            .param("rateLimitOpsPerSec", metadata.rateLimitOpsPerSec(), Types.INTEGER)
                            .param("versioning", metadata.versioningJson())
                            .param("createdAt", ts(metadata.createdAt()))
                            .param("lastUsedAt", ts(metadata.lastUsedAt()))
                            .update();
                    return findQueue(metadata.namespaceId(), metadata.name());
                });
    }

    @Override
    public List<TaskQueueMetadata> listTaskQueues(UUID namespaceId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".task_queue_metadata WHERE namespace_id = :namespaceId"
                                                + " ORDER BY name")
                                .param("namespaceId", namespaceId)
                                .query((rs, rowNum) -> mapQueue(rs))
                                .list());
    }

    @Override
    public RequestIdRecord getRequestIdRecord(UUID namespaceId, String workflowId, String requestId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".request_id_records"
                                                + " WHERE namespace_id = :namespaceId"
                                                + " AND workflow_id = :workflowId"
                                                + " AND request_id = :requestId")
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("requestId", requestId)
                                .query(
                                        (rs, rowNum) ->
                                                new RequestIdRecord(
                                                        uuid(rs, "namespace_id"),
                                                        rs.getString("workflow_id"),
                                                        rs.getString("request_id"),
                                                        uuid(rs, "run_id"),
                                                        instant(rs, "created_at")))
                                .optional()
                                .orElse(null));
    }

    @Override
    public void putRequestIdRecord(RequestIdRecord record) {
        tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".request_id_records (namespace_id, workflow_id, request_id, run_id,"
                                    + " created_at)"
                                    + " VALUES (:namespaceId, :workflowId, :requestId, :runId, :createdAt)"
                                    + " ON CONFLICT (namespace_id, workflow_id, request_id) DO NOTHING";
                    jdbc.sql(sql)
                            .param("namespaceId", record.namespaceId())
                            .param("workflowId", record.workflowId())
                            .param("requestId", record.requestId())
                            .param("runId", record.runId())
                            .param("createdAt", ts(record.createdAt()))
                            .update();
                    return null;
                });
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".cluster_metadata LIMIT 1")
                                .query((rs, rowNum) -> mapClusterMetadata(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public ClusterMetadata createClusterIfAbsent(
            ClusterMetadata metadata, List<ShardGroup> groups, List<ShardPlacement> placements) {
        return tx.execute(
                status -> {
                    jdbc.sql("SELECT pg_advisory_xact_lock(hashtext('fuseflow.cluster_metadata'))")
                            .query((rs, rowNum) -> 1)
                            .single();
                    ClusterMetadata existing =
                            jdbc.sql("SELECT * FROM " + schema + ".cluster_metadata LIMIT 1")
                                    .query((rs, rowNum) -> mapClusterMetadata(rs))
                                    .optional()
                                    .orElse(null);
                    if (existing != null) {
                        return existing;
                    }
                    jdbc.sql(
                                    "INSERT INTO "
                                            + schema
                                            + ".cluster_metadata (cluster_id, shard_count, ring_version,"
                                            + " created_at, schema_version)"
                                            + " VALUES (:clusterId, :shardCount, :ringVersion, :createdAt,"
                                            + " :schemaVersion)")
                            .param("clusterId", metadata.clusterId())
                            .param("shardCount", metadata.shardCount())
                            .param("ringVersion", metadata.ringVersion())
                            .param("createdAt", ts(metadata.createdAt()))
                            .param("schemaVersion", metadata.schemaVersion())
                            .update();
                    String insertGroup =
                            "INSERT INTO "
                                    + schema
                                    + ".shard_groups (group_id, endpoint, weight, status, added_at)"
                                    + " VALUES (:groupId, :endpoint, :weight, :status, :addedAt)";
                    for (ShardGroup group : groups) {
                        jdbc.sql(insertGroup)
                                .param("groupId", group.groupId())
                                .param("endpoint", group.endpoint())
                                .param("weight", group.weight())
                                .param("status", group.status().name())
                                .param("addedAt", ts(group.addedAt()))
                                .update();
                    }
                    if (!placements.isEmpty()) {
                        String insertPlacement =
                                "INSERT INTO "
                                        + schema
                                        + ".shard_placement (shard_id, group_id, status, version,"
                                        + " updated_at)"
                                        + " VALUES (:shardId, :groupId, :status, :version, :updatedAt)";
                        JdbcClient.BatchSpec batch = jdbc.sql(insertPlacement).batch();
                        for (ShardPlacement placement : placements) {
                            batch.entry(
                                    entry ->
                                            entry.param("shardId", placement.shardId())
                                                    .param("groupId", placement.groupId())
                                                    .param("status", placement.status().name())
                                                    .param("version", placement.version())
                                                    .param("updatedAt", ts(placement.updatedAt())));
                        }
                        batch.update();
                    }
                    return mapClusterMetadataFrom(metadata);
                });
    }

    @Override
    public List<ShardGroup> listShardGroups() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".shard_groups ORDER BY group_id")
                                .query((rs, rowNum) -> mapShardGroup(rs))
                                .list());
    }

    @Override
    public List<ShardPlacement> listShardPlacements() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".shard_placement ORDER BY shard_id")
                                .query((rs, rowNum) -> mapShardPlacement(rs))
                                .list());
    }

    @Override
    public ShardPlacement getShardPlacement(int shardId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".shard_placement WHERE shard_id = :shardId")
                                .param("shardId", shardId)
                                .query((rs, rowNum) -> mapShardPlacement(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public ClusterMetadata addShardGroup(ShardGroup group, long expectedRingVersion) {
        return tx.execute(
                status -> {
                    jdbc.sql("SELECT pg_advisory_xact_lock(hashtext('fuseflow.cluster_metadata'))")
                            .query((rs, rowNum) -> 1)
                            .single();
                    ClusterMetadata current =
                            jdbc.sql("SELECT * FROM " + schema + ".cluster_metadata LIMIT 1")
                                    .query((rs, rowNum) -> mapClusterMetadata(rs))
                                    .optional()
                                    .orElse(null);
                    if (current == null) {
                        throw new StoreException.NotFound("Cluster topology is not initialized");
                    }
                    if (current.ringVersion() != expectedRingVersion) {
                        throw new StoreException.Conflict(
                                "Ring version mismatch: expected "
                                        + expectedRingVersion
                                        + " but found "
                                        + current.ringVersion());
                    }
                    try {
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".shard_groups (group_id, endpoint, weight, status,"
                                                + " added_at) VALUES (:groupId, :endpoint, :weight,"
                                                + " :status, :addedAt)")
                                .param("groupId", group.groupId())
                                .param("endpoint", group.endpoint())
                                .param("weight", group.weight())
                                .param("status", group.status().name())
                                .param("addedAt", ts(group.addedAt()))
                                .update();
                    } catch (DataAccessException e) {
                        if (PostgresSupport.isUniqueViolation(e)) {
                            throw new StoreException.AlreadyExists(
                                    "Shard group already exists: " + group.groupId());
                        }
                        throw e;
                    }
                    long nextVersion = current.ringVersion() + 1;
                    jdbc.sql(
                                    "UPDATE "
                                            + schema
                                            + ".cluster_metadata SET ring_version = :ringVersion")
                            .param("ringVersion", nextVersion)
                            .update();
                    return new ClusterMetadata(
                            current.clusterId(),
                            current.shardCount(),
                            nextVersion,
                            current.createdAt(),
                            current.schemaVersion());
                });
    }

    @Override
    public ClusterMetadata applyShardPlan(
            long ringVersion, List<ShardPlacement> placements, List<ShardMove> moves) {
        return tx.execute(
                status -> {
                    jdbc.sql("SELECT pg_advisory_xact_lock(hashtext('fuseflow.cluster_metadata'))")
                            .query((rs, rowNum) -> 1)
                            .single();
                    ClusterMetadata current =
                            jdbc.sql("SELECT * FROM " + schema + ".cluster_metadata LIMIT 1")
                                    .query((rs, rowNum) -> mapClusterMetadata(rs))
                                    .optional()
                                    .orElse(null);
                    if (current == null) {
                        throw new StoreException.NotFound("Cluster topology is not initialized");
                    }
                    String updatePlacement =
                            "UPDATE "
                                    + schema
                                    + ".shard_placement SET group_id = :groupId, status = :status,"
                                    + " version = :version, updated_at = :updatedAt"
                                    + " WHERE shard_id = :shardId";
                    JdbcClient.BatchSpec placementBatch = jdbc.sql(updatePlacement).batch();
                    for (ShardPlacement placement : placements) {
                        placementBatch.entry(
                                entry ->
                                        entry.param("groupId", placement.groupId())
                                                .param("status", placement.status().name())
                                                .param("version", placement.version())
                                                .param("updatedAt", ts(placement.updatedAt()))
                                                .param("shardId", placement.shardId()));
                    }
                    placementBatch.update();
                    for (ShardMove move : moves) {
                        Long active =
                                jdbc.sql(
                                                "SELECT count(*) FROM "
                                                        + schema
                                                        + ".shard_moves WHERE shard_id = :shardId"
                                                        + " AND state NOT IN ('DONE', 'FAILED')")
                                        .param("shardId", move.shardId())
                                        .query((rs, rowNum) -> rs.getLong(1))
                                        .single();
                        if (active != null && active > 0) {
                            continue;
                        }
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".shard_moves (move_id, shard_id, from_group,"
                                                + " to_group, state, started_at, updated_at, attempt,"
                                                + " error) VALUES (:moveId, :shardId, :fromGroup,"
                                                + " :toGroup, :state, :startedAt, :updatedAt, :attempt,"
                                                + " :error)")
                                .param("moveId", move.moveId())
                                .param("shardId", move.shardId())
                                .param("fromGroup", move.fromGroup())
                                .param("toGroup", move.toGroup())
                                .param("state", move.state().name())
                                .param("startedAt", ts(move.startedAt()))
                                .param("updatedAt", ts(move.updatedAt()))
                                .param("attempt", move.attempt())
                                .param("error", move.error())
                                .update();
                    }
                    return current;
                });
    }

    @Override
    public List<ShardMove> listShardMoves() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".shard_moves ORDER BY shard_id, started_at")
                                .query((rs, rowNum) -> mapShardMove(rs))
                                .list());
    }

    @Override
    public ShardMove getShardMove(UUID moveId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".shard_moves WHERE move_id = :moveId")
                                .param("moveId", moveId)
                                .query((rs, rowNum) -> mapShardMove(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public ShardPlacement flipShardPlacement(
            int shardId, String groupId, long version, Instant updatedAt) {
        return tx.execute(
                status -> {
                    int updated =
                            jdbc.sql(
                                            "UPDATE "
                                                    + schema
                                                    + ".shard_placement SET group_id = :groupId,"
                                                    + " status = 'ACTIVE', version = :version,"
                                                    + " updated_at = :updatedAt"
                                                    + " WHERE shard_id = :shardId")
                                    .param("groupId", groupId)
                                    .param("version", version)
                                    .param("updatedAt", ts(updatedAt))
                                    .param("shardId", shardId)
                                    .update();
                    if (updated == 0) {
                        throw new StoreException.NotFound(
                                "No shard placement row for shard " + shardId);
                    }
                    return jdbc.sql(
                                    "SELECT * FROM "
                                            + schema
                                            + ".shard_placement WHERE shard_id = :shardId")
                            .param("shardId", shardId)
                            .query((rs, rowNum) -> mapShardPlacement(rs))
                            .single();
                });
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
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "UPDATE "
                                                + schema
                                                + ".shard_moves SET state = :newState,"
                                                + " updated_at = :updatedAt, finished_at = :finishedAt,"
                                                + " error = :error, attempt = :attempt"
                                                + " WHERE move_id = :moveId AND state = :expectedState")
                                .param("newState", newState.name())
                                .param("updatedAt", ts(updatedAt))
                                .param("finishedAt", ts(finishedAt))
                                .param("error", error)
                                .param("attempt", attempt)
                                .param("moveId", moveId)
                                .param("expectedState", expectedState.name())
                                .update()
                                > 0);
    }

    @Override
    public ShardMove startShardMove(UUID moveId, Instant now) {
        return tx.execute(
                status -> {
                    jdbc.sql(
                                    "UPDATE "
                                            + schema
                                            + ".shard_moves SET state = 'FENCING',"
                                            + " updated_at = :now, error = NULL"
                                            + " WHERE move_id = :moveId AND state = 'PLANNED'")
                            .param("now", ts(now))
                            .param("moveId", moveId)
                            .update();
                    return jdbc.sql(
                                    "SELECT * FROM "
                                            + schema
                                            + ".shard_moves WHERE move_id = :moveId")
                            .param("moveId", moveId)
                            .query((rs, rowNum) -> mapShardMove(rs))
                            .single();
                });
    }

    @Override
    public ShardMove retryShardMove(UUID moveId, Instant now) {
        return tx.execute(
                status -> {
                    jdbc.sql(
                                    "UPDATE "
                                            + schema
                                            + ".shard_moves SET state = 'FENCING', error = NULL,"
                                            + " updated_at = :now, finished_at = NULL,"
                                            + " attempt = attempt + 1"
                                            + " WHERE move_id = :moveId AND state = 'FAILED'")
                            .param("now", ts(now))
                            .param("moveId", moveId)
                            .update();
                    return jdbc.sql(
                                    "SELECT * FROM "
                                            + schema
                                            + ".shard_moves WHERE move_id = :moveId")
                            .param("moveId", moveId)
                            .query((rs, rowNum) -> mapShardMove(rs))
                            .single();
                });
    }

    @Override
    public Schedule createSchedule(Schedule schedule) {
        return tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".schedules (namespace_id, schedule_id, spec, action, overlap_policy,"
                                    + " catch_up_window_ms, jitter_ms, paused, next_fire_time, last_fire_time,"
                                    + " version, created_at, updated_at)"
                                    + " VALUES (:namespaceId, :scheduleId, CAST(:spec AS jsonb),"
                                    + " CAST(:action AS jsonb), :overlapPolicy, :catchUpWindowMs, :jitterMs,"
                                    + " :paused, :nextFireTime, :lastFireTime, 0, :createdAt, :updatedAt)";
                    try {
                        jdbc.sql(sql)
                                .param("namespaceId", schedule.namespaceId())
                                .param("scheduleId", schedule.scheduleId())
                                .param("spec", schedule.specJson())
                                .param("action", schedule.actionJson())
                                .param("overlapPolicy", schedule.overlapPolicy())
                                .param("catchUpWindowMs", schedule.catchUpWindowMs())
                                .param("jitterMs", schedule.jitterMs())
                                .param("paused", schedule.paused())
                                .param("nextFireTime", ts(schedule.nextFireTime()))
                                .param("lastFireTime", ts(schedule.lastFireTime()))
                                .param("createdAt", ts(schedule.createdAt()))
                                .param("updatedAt", ts(schedule.updatedAt()))
                                .update();
                    } catch (DataAccessException e) {
                        if (PostgresSupport.isUniqueViolation(e)) {
                            throw new StoreException.AlreadyExists(
                                    "Schedule already exists: " + schedule.scheduleId());
                        }
                        throw e;
                    }
                    return findSchedule(schedule.namespaceId(), schedule.scheduleId());
                });
    }

    @Override
    public Schedule getSchedule(UUID namespaceId, String scheduleId) {
        return tx.execute(status -> findSchedule(namespaceId, scheduleId));
    }

    @Override
    public Schedule updateSchedule(Schedule schedule, long expectedVersion) {
        return tx.execute(
                status -> {
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".schedules SET spec = CAST(:spec AS jsonb),"
                                    + " action = CAST(:action AS jsonb), overlap_policy = :overlapPolicy,"
                                    + " catch_up_window_ms = :catchUpWindowMs, jitter_ms = :jitterMs,"
                                    + " paused = :paused, next_fire_time = :nextFireTime,"
                                    + " last_fire_time = :lastFireTime, updated_at = :updatedAt,"
                                    + " version = version + 1"
                                    + " WHERE namespace_id = :namespaceId AND schedule_id = :scheduleId"
                                    + " AND version = :expectedVersion";
                    int updated =
                            jdbc.sql(sql)
                                    .param("spec", schedule.specJson())
                                    .param("action", schedule.actionJson())
                                    .param("overlapPolicy", schedule.overlapPolicy())
                                    .param("catchUpWindowMs", schedule.catchUpWindowMs())
                                    .param("jitterMs", schedule.jitterMs())
                                    .param("paused", schedule.paused())
                                    .param("nextFireTime", ts(schedule.nextFireTime()))
                                    .param("lastFireTime", ts(schedule.lastFireTime()))
                                    .param(
                                            "updatedAt",
                                            ts(
                                                    schedule.updatedAt() == null
                                                            ? Instant.now()
                                                            : schedule.updatedAt()))
                                    .param("namespaceId", schedule.namespaceId())
                                    .param("scheduleId", schedule.scheduleId())
                                    .param("expectedVersion", expectedVersion)
                                    .update();
                    if (updated == 0) {
                        Schedule current =
                                findSchedule(schedule.namespaceId(), schedule.scheduleId());
                        if (current == null) {
                            throw new StoreException.NotFound(
                                    "Schedule not found: " + schedule.scheduleId());
                        }
                        throw new StoreException.Conflict(
                                "Schedule version mismatch: expected " + expectedVersion);
                    }
                    return findSchedule(schedule.namespaceId(), schedule.scheduleId());
                });
    }

    @Override
    public void updateScheduleState(
            UUID namespaceId,
            String scheduleId,
            boolean paused,
            Instant lastFireTime,
            Instant nextFireTime) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "UPDATE "
                                            + schema
                                            + ".schedules SET paused = :paused,"
                                            + " last_fire_time = COALESCE(:lastFireTime, last_fire_time),"
                                            + " next_fire_time = :nextFireTime, updated_at = :updatedAt"
                                            + " WHERE namespace_id = :namespaceId AND schedule_id = :scheduleId")
                            .param("paused", paused)
                            .param("lastFireTime", ts(lastFireTime))
                            .param("nextFireTime", ts(nextFireTime))
                            .param("updatedAt", ts(Instant.now()))
                            .param("namespaceId", namespaceId)
                            .param("scheduleId", scheduleId)
                            .update();
                    return null;
                });
    }

    @Override
    public void deleteSchedule(UUID namespaceId, String scheduleId) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".schedules WHERE namespace_id = :namespaceId"
                                            + " AND schedule_id = :scheduleId")
                            .param("namespaceId", namespaceId)
                            .param("scheduleId", scheduleId)
                            .update();
                    return null;
                });
    }

    @Override
    public List<Schedule> listSchedules(UUID namespaceId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM " + schema
                                                + ".schedules WHERE namespace_id = :namespaceId"
                                                + " ORDER BY schedule_id")
                                .param("namespaceId", namespaceId)
                                .query((rs, rowNum) -> mapSchedule(rs))
                                .list());
    }

    @Override
    public int countSchedules(UUID namespaceId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT count(*) FROM " + schema
                                                + ".schedules WHERE namespace_id = :namespaceId")
                                .param("namespaceId", namespaceId)
                                .query(Integer.class)
                                .single());
    }

    @Override
    public void addScheduleRun(ScheduleRun run) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "INSERT INTO "
                                            + schema
                                            + ".schedule_runs (namespace_id, schedule_id, fire_time, fire_key,"
                                            + " workflow_id, run_id, outcome, message, created_at)"
                                            + " VALUES (:namespaceId, :scheduleId, :fireTime, :fireKey,"
                                            + " :workflowId, :runId, :outcome, :message, :createdAt)"
                                            + " ON CONFLICT (namespace_id, schedule_id, fire_key) DO NOTHING")
                            .param("namespaceId", run.namespaceId())
                            .param("scheduleId", run.scheduleId())
                            .param("fireTime", ts(run.fireTime()))
                            .param("fireKey", run.fireKey())
                            .param("workflowId", run.workflowId())
                            .param("runId", run.runId())
                            .param("outcome", run.outcome())
                            .param("message", run.message())
                            .param(
                                    "createdAt",
                                    ts(run.createdAt() == null ? Instant.now() : run.createdAt()))
                            .update();
                    return null;
                });
    }

    @Override
    public List<ScheduleRun> listScheduleRuns(
            UUID namespaceId, String scheduleId, int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM " + schema
                                                + ".schedule_runs WHERE namespace_id = :namespaceId"
                                                + " AND schedule_id = :scheduleId"
                                                + " ORDER BY created_at DESC, run_seq DESC LIMIT :limit")
                                .param("namespaceId", namespaceId)
                                .param("scheduleId", scheduleId)
                                .param("limit", safeLimit)
                                .query((rs, rowNum) -> mapScheduleRun(rs))
                                .list());
    }

    @Override
    public ScheduleRun getScheduleRun(UUID namespaceId, String scheduleId, String fireKey) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM " + schema
                                                + ".schedule_runs WHERE namespace_id = :namespaceId"
                                                + " AND schedule_id = :scheduleId AND fire_key = :fireKey")
                                .param("namespaceId", namespaceId)
                                .param("scheduleId", scheduleId)
                                .param("fireKey", fireKey)
                                .query((rs, rowNum) -> mapScheduleRun(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public void deleteScheduleRuns(UUID namespaceId, String scheduleId) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".schedule_runs WHERE namespace_id = :namespaceId"
                                            + " AND schedule_id = :scheduleId")
                            .param("namespaceId", namespaceId)
                            .param("scheduleId", scheduleId)
                            .update();
                    return null;
                });
    }

    @Override
    public void putArchiveIndex(ArchiveIndexRecord record) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "INSERT INTO "
                                            + schema
                                            + ".archive_index (namespace_id, workflow_id, run_id,"
                                            + " namespace_name, history_uri, visibility_uri, archived_at)"
                                            + " VALUES (:namespaceId, :workflowId, :runId, :namespaceName,"
                                            + " :historyUri, :visibilityUri, :archivedAt)"
                                            + " ON CONFLICT (namespace_id, workflow_id, run_id) DO UPDATE SET"
                                            + " namespace_name = EXCLUDED.namespace_name,"
                                            + " history_uri = EXCLUDED.history_uri,"
                                            + " visibility_uri = EXCLUDED.visibility_uri,"
                                            + " archived_at = EXCLUDED.archived_at")
                            .param("namespaceId", record.namespaceId())
                            .param("workflowId", record.workflowId())
                            .param("runId", record.runId())
                            .param("namespaceName", record.namespaceName())
                            .param("historyUri", record.historyUri())
                            .param("visibilityUri", record.visibilityUri())
                            .param("archivedAt", ts(record.archivedAt()))
                            .update();
                    return null;
                });
    }

    @Override
    public ArchiveIndexRecord getArchiveIndex(UUID namespaceId, String workflowId, UUID runId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM " + schema
                                                + ".archive_index WHERE namespace_id = :namespaceId"
                                                + " AND workflow_id = :workflowId AND run_id = :runId")
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("runId", runId)
                                .query((rs, rowNum) -> mapArchiveIndex(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public ArchiveIndexRecord getLatestArchiveIndex(UUID namespaceId, String workflowId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM " + schema
                                                + ".archive_index WHERE namespace_id = :namespaceId"
                                                + " AND workflow_id = :workflowId"
                                                + " ORDER BY archived_at DESC, run_id DESC LIMIT 1")
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .query((rs, rowNum) -> mapArchiveIndex(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public DashboardUser createUser(DashboardUser user) {
        return tx.execute(
                status -> {
                    try {
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".users (user_id, username, password_hash, role,"
                                                + " namespace_bindings, disabled, created_at, updated_at)"
                                                + " VALUES (:userId, :username, :passwordHash, :role, "
                                                + " CAST(:namespaces AS jsonb), :disabled, :createdAt, :updatedAt)")
                                .param("userId", user.userId())
                                .param("username", user.username())
                                .param("passwordHash", user.passwordHash())
                                .param("role", user.role())
                                .param("namespaces", Json.write(user.namespaces()), Types.VARCHAR)
                                .param("disabled", user.disabled())
                                .param("createdAt", ts(user.createdAt()))
                                .param("updatedAt", ts(user.updatedAt()))
                                .update();
                    } catch (DataAccessException e) {
                        if (PostgresSupport.isUniqueViolation(e)) {
                            throw new StoreException.AlreadyExists(
                                    "User already exists: " + user.username());
                        }
                        throw e;
                    }
                    return user;
                });
    }

    @Override
    public DashboardUser getUserByUsername(String username) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".users WHERE username = :username")
                                .param("username", username)
                                .query((rs, rowNum) -> mapUser(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public DashboardUser getUserById(UUID userId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".users WHERE user_id = :userId")
                                .param("userId", userId)
                                .query((rs, rowNum) -> mapUser(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public List<DashboardUser> listUsers() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".users ORDER BY username")
                                .query((rs, rowNum) -> mapUser(rs))
                                .list());
    }

    @Override
    public DashboardUser updateUser(DashboardUser user) {
        return tx.execute(
                status -> {
                    int updated =
                            jdbc.sql(
                                            "UPDATE "
                                                    + schema
                                                    + ".users SET password_hash = :passwordHash, role = :role,"
                                                    + " namespace_bindings = CAST(:namespaces AS jsonb),"
                                                    + " disabled = :disabled, updated_at = :updatedAt"
                                                    + " WHERE user_id = :userId")
                                    .param("passwordHash", user.passwordHash())
                                    .param("role", user.role())
                                    .param(
                                            "namespaces",
                                            Json.write(user.namespaces()),
                                            Types.VARCHAR)
                                    .param("disabled", user.disabled())
                                    .param("updatedAt", ts(user.updatedAt()))
                                    .param("userId", user.userId())
                                    .update();
                    if (updated == 0) {
                        throw new StoreException.NotFound(
                                "User not found: " + user.username());
                    }
                    return user;
                });
    }

    @Override
    public void createRefreshToken(RefreshTokenRecord token) {
        tx.execute(
                status ->
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".refresh_tokens (token_hash, user_id, issued_at,"
                                                + " expires_at, revoked_at)"
                                                + " VALUES (:tokenHash, :userId, :issuedAt, :expiresAt, :revokedAt)")
                                .param("tokenHash", token.tokenHash())
                                .param("userId", token.userId())
                                .param("issuedAt", ts(token.issuedAt()))
                                .param("expiresAt", ts(token.expiresAt()))
                                .param("revokedAt", ts(token.revokedAt()))
                                .update());
    }

    @Override
    public RefreshTokenRecord getRefreshToken(String tokenHash) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".refresh_tokens WHERE token_hash = :tokenHash")
                                .param("tokenHash", tokenHash)
                                .query(
                                        (rs, rowNum) ->
                                                new RefreshTokenRecord(
                                                        rs.getString("token_hash"),
                                                        uuid(rs, "user_id"),
                                                        instant(rs, "issued_at"),
                                                        instant(rs, "expires_at"),
                                                        instant(rs, "revoked_at")))
                                .optional()
                                .orElse(null));
    }

    @Override
    public void revokeRefreshToken(String tokenHash, Instant revokedAt) {
        tx.execute(
                status ->
                        jdbc.sql(
                                        "UPDATE "
                                                + schema
                                                + ".refresh_tokens SET revoked_at = :revokedAt"
                                                + " WHERE token_hash = :tokenHash AND revoked_at IS NULL")
                                .param("revokedAt", ts(revokedAt))
                                .param("tokenHash", tokenHash)
                                .update());
    }

    @Override
    public ApiKeyRecord createApiKey(ApiKeyRecord apiKey) {
        return tx.execute(
                status -> {
                    try {
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".api_keys (key_id, key_hash, namespace_id, scope,"
                                                + " created_at, revoked_at, last_used_at)"
                                                + " VALUES (:keyId, :keyHash, :namespaceId, :scope,"
                                                + " :createdAt, :revokedAt, :lastUsedAt)")
                                .param("keyId", apiKey.keyId())
                                .param("keyHash", apiKey.keyHash())
                                .param("namespaceId", apiKey.namespaceId(), Types.OTHER)
                                .param("scope", apiKey.scope())
                                .param("createdAt", ts(apiKey.createdAt()))
                                .param("revokedAt", ts(apiKey.revokedAt()))
                                .param("lastUsedAt", ts(apiKey.lastUsedAt()))
                                .update();
                    } catch (DataAccessException e) {
                        if (PostgresSupport.isUniqueViolation(e)) {
                            throw new StoreException.AlreadyExists("API key already exists");
                        }
                        throw e;
                    }
                    return apiKey;
                });
    }

    @Override
    public ApiKeyRecord getApiKeyByHash(String keyHash) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".api_keys WHERE key_hash = :keyHash")
                                .param("keyHash", keyHash)
                                .query((rs, rowNum) -> mapApiKey(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public List<ApiKeyRecord> listApiKeys() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".api_keys ORDER BY created_at, key_id")
                                .query((rs, rowNum) -> mapApiKey(rs))
                                .list());
    }

    @Override
    public void revokeApiKey(UUID keyId, Instant revokedAt) {
        tx.execute(
                status -> {
                    int updated =
                            jdbc.sql(
                                            "UPDATE "
                                                    + schema
                                                    + ".api_keys SET revoked_at = :revokedAt"
                                                    + " WHERE key_id = :keyId AND revoked_at IS NULL")
                                    .param("revokedAt", ts(revokedAt))
                                    .param("keyId", keyId)
                                    .update();
                    if (updated == 0) {
                        ApiKeyRecord existing =
                                jdbc.sql(
                                                "SELECT * FROM "
                                                        + schema
                                                        + ".api_keys WHERE key_id = :keyId")
                                        .param("keyId", keyId)
                                        .query((rs, rowNum) -> mapApiKey(rs))
                                        .optional()
                                        .orElse(null);
                        if (existing == null) {
                            throw new StoreException.NotFound("API key not found: " + keyId);
                        }
                    }
                    return null;
                });
    }

    private static DashboardUser mapUser(ResultSet rs) throws SQLException {
        String bindings = rs.getString("namespace_bindings");
        String[] values = bindings == null ? new String[0] : Json.read(bindings, String[].class);
        return new DashboardUser(
                uuid(rs, "user_id"),
                rs.getString("username"),
                rs.getString("password_hash"),
                rs.getString("role"),
                Arrays.asList(values),
                rs.getBoolean("disabled"),
                instant(rs, "created_at"),
                instant(rs, "updated_at"));
    }

    private static ApiKeyRecord mapApiKey(ResultSet rs) throws SQLException {
        return new ApiKeyRecord(
                uuid(rs, "key_id"),
                rs.getString("key_hash"),
                uuid(rs, "namespace_id"),
                rs.getString("scope"),
                instant(rs, "created_at"),
                instant(rs, "revoked_at"),
                instant(rs, "last_used_at"));
    }

    @Override
    public void deleteTaskQueues(UUID namespaceId) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".task_queue_metadata WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    return null;
                });
    }

    private static Schedule mapSchedule(ResultSet rs) throws SQLException {
        return Schedule.builder()
                .namespaceId(uuid(rs, "namespace_id"))
                .scheduleId(rs.getString("schedule_id"))
                .specJson(rs.getString("spec"))
                .actionJson(rs.getString("action"))
                .overlapPolicy(rs.getString("overlap_policy"))
                .catchUpWindowMs(rs.getLong("catch_up_window_ms"))
                .jitterMs(rs.getLong("jitter_ms"))
                .paused(rs.getBoolean("paused"))
                .nextFireTime(instant(rs, "next_fire_time"))
                .lastFireTime(instant(rs, "last_fire_time"))
                .version(rs.getLong("version"))
                .createdAt(instant(rs, "created_at"))
                .updatedAt(instant(rs, "updated_at"))
                .build();
    }

    private static ScheduleRun mapScheduleRun(ResultSet rs) throws SQLException {
        return new ScheduleRun(
                uuid(rs, "namespace_id"),
                rs.getString("schedule_id"),
                instant(rs, "fire_time"),
                rs.getString("fire_key"),
                rs.getString("workflow_id"),
                uuid(rs, "run_id"),
                rs.getString("outcome"),
                rs.getString("message"),
                instant(rs, "created_at"));
    }

    private static ArchiveIndexRecord mapArchiveIndex(ResultSet rs) throws SQLException {
        return new ArchiveIndexRecord(
                uuid(rs, "namespace_id"),
                rs.getString("workflow_id"),
                uuid(rs, "run_id"),
                rs.getString("namespace_name"),
                rs.getString("history_uri"),
                rs.getString("visibility_uri"),
                instant(rs, "archived_at"));
    }

    private Schedule findSchedule(UUID namespaceId, String scheduleId) {
        return jdbc.sql(
                        "SELECT * FROM " + schema
                                + ".schedules WHERE namespace_id = :namespaceId"
                                + " AND schedule_id = :scheduleId")
                .param("namespaceId", namespaceId)
                .param("scheduleId", scheduleId)
                .query((rs, rowNum) -> mapSchedule(rs))
                .optional()
                .orElse(null);
    }

    private static ClusterMetadata mapClusterMetadata(ResultSet rs) throws SQLException {
        return mapClusterMetadataFrom(
                uuid(rs, "cluster_id"),
                rs.getInt("shard_count"),
                rs.getLong("ring_version"),
                instant(rs, "created_at"),
                rs.getString("schema_version"));
    }

    private static ClusterMetadata mapClusterMetadataFrom(ClusterMetadata metadata) {
        return mapClusterMetadataFrom(
                metadata.clusterId(),
                metadata.shardCount(),
                metadata.ringVersion(),
                metadata.createdAt(),
                metadata.schemaVersion());
    }

    private static ClusterMetadata mapClusterMetadataFrom(
            UUID clusterId,
            int shardCount,
            long ringVersion,
            Instant createdAt,
            String schemaVersion) {
        return new ClusterMetadata(clusterId, shardCount, ringVersion, createdAt, schemaVersion);
    }

    private static ShardGroup mapShardGroup(ResultSet rs) throws SQLException {
        return new ShardGroup(
                rs.getString("group_id"),
                rs.getString("endpoint"),
                rs.getInt("weight"),
                ShardGroup.Status.valueOf(rs.getString("status")),
                instant(rs, "added_at"));
    }

    private static ShardPlacement mapShardPlacement(ResultSet rs) throws SQLException {
        return new ShardPlacement(
                rs.getInt("shard_id"),
                rs.getString("group_id"),
                ShardPlacement.Status.valueOf(rs.getString("status")),
                rs.getLong("version"),
                instant(rs, "updated_at"));
    }

    private static ShardMove mapShardMove(ResultSet rs) throws SQLException {
        return new ShardMove(
                uuid(rs, "move_id"),
                rs.getInt("shard_id"),
                rs.getString("from_group"),
                rs.getString("to_group"),
                ShardMove.State.valueOf(rs.getString("state")),
                instant(rs, "started_at"),
                instant(rs, "finished_at"),
                instant(rs, "updated_at"),
                rs.getInt("attempt"),
                rs.getString("error"));
    }

    private Namespace findById(UUID namespaceId) {
        return jdbc.sql("SELECT * FROM " + schema + ".namespaces WHERE namespace_id = :namespaceId")
                .param("namespaceId", namespaceId)
                .query((rs, rowNum) -> mapNamespace(rs))
                .optional()
                .orElse(null);
    }

    private TaskQueueMetadata findQueue(UUID namespaceId, String name) {
        return jdbc.sql(
                        "SELECT * FROM "
                                + schema
                                + ".task_queue_metadata WHERE namespace_id = :namespaceId AND name = :name")
                .param("namespaceId", namespaceId)
                .param("name", name)
                .query((rs, rowNum) -> mapQueue(rs))
                .optional()
                .orElse(null);
    }
}
