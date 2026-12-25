package io.fuseflow.persistence.postgres;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ServiceNode.NodeRole;
import io.fuseflow.persistence.spi.model.ShardGroup;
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
        return tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".task_queue_metadata (namespace_id, name, partition_count,"
                                    + " rate_limit_ops_per_sec, versioning, created_at, last_used_at)"
                                    + " VALUES (:namespaceId, :name, 4, NULL, NULL, :createdAt, :lastUsedAt)"
                                    + " ON CONFLICT (namespace_id, name) DO NOTHING";
                    jdbc.sql(sql)
                            .param("namespaceId", namespaceId)
                            .param("name", name)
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
                                    + " partition_count = EXCLUDED.partition_count,"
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
