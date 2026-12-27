package io.fuseflow.persistence.postgres;

import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskState;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.PartitionLease;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static io.fuseflow.persistence.postgres.PostgresSupport.instant;
import static io.fuseflow.persistence.postgres.PostgresSupport.ts;
import static io.fuseflow.persistence.postgres.PostgresSupport.uuid;

/**
 * Postgres implementation of {@link TaskStore}.
 */
public final class PostgresTaskStore implements TaskStore {

    public static final String DEFAULT_SCHEMA = "tasks";
    public static final int DEFAULT_READY_BACKLOG_CAP = 100_000;

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final String schema;
    private final int readyBacklogCap;

    public PostgresTaskStore(DataSource dataSource) {
        this(dataSource, DEFAULT_SCHEMA, DEFAULT_READY_BACKLOG_CAP);
    }

    public PostgresTaskStore(DataSource dataSource, String schema) {
        this(dataSource, schema, DEFAULT_READY_BACKLOG_CAP);
    }

    public PostgresTaskStore(DataSource dataSource, String schema, int readyBacklogCap) {
        this.schema = PostgresSupport.schema(schema);
        if (readyBacklogCap < 1) {
            throw new IllegalArgumentException("readyBacklogCap must be positive");
        }
        this.readyBacklogCap = readyBacklogCap;
        this.jdbc = PostgresSupport.jdbcClient(dataSource);
        this.tx = PostgresSupport.transactionTemplate(dataSource);
    }

    private static Partition mapPartition(ResultSet rs) throws SQLException {
        return new Partition(
                uuid(rs, "namespace_id"),
                rs.getString("queue_name"),
                rs.getString("partition_key"),
                rs.getString("owner_id"),
                rs.getLong("range_id"),
                instant(rs, "lease_expires_at"),
                instant(rs, "updated_at"));
    }

    private static MatchingTask mapTask(ResultSet rs) throws SQLException {
        return new MatchingTask(
                uuid(rs, "namespace_id"),
                rs.getString("queue_name"),
                rs.getString("partition_key"),
                uuid(rs, "task_id"),
                MatchingTaskKind.valueOf(rs.getString("task_kind")),
                rs.getString("routing_key"),
                rs.getString("payload"),
                MatchingTaskState.valueOf(rs.getString("state")),
                instant(rs, "delivery_lease_expires_at"),
                instant(rs, "created_at"));
    }

    @Override
    public Partition getPartition(UUID namespaceId, String queueName, String partitionKey) {
        return tx.execute(status -> findPartition(namespaceId, queueName, partitionKey));
    }

    @Override
    public Partition claimPartition(
            UUID namespaceId, String queueName, String partitionKey, String ownerId, Duration ttl) {
        return tx.execute(
                status -> {
                    String ensureSql =
                            "INSERT INTO "
                                    + schema
                                    + ".queue_partitions (namespace_id, queue_name, partition_key, range_id,"
                                    + " updated_at) VALUES (:namespaceId, :queueName, :partitionKey, 0, now())"
                                    + " ON CONFLICT (namespace_id, queue_name, partition_key) DO NOTHING";
                    jdbc.sql(ensureSql)
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .update();
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".queue_partitions SET owner_id = :ownerId, range_id = range_id + 1,"
                                    + " lease_expires_at = now() + (:ttlMillis * interval '1 millisecond'),"
                                    + " updated_at = now()"
                                    + " WHERE namespace_id = :namespaceId AND queue_name = :queueName"
                                    + " AND partition_key = :partitionKey"
                                    + " AND (owner_id IS NULL OR lease_expires_at <= now()) RETURNING *";
                    return jdbc.sql(sql)
                            .param("ownerId", ownerId)
                            .param("ttlMillis", ttl.toMillis())
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .query((rs, rowNum) -> mapPartition(rs))
                            .optional()
                            .orElse(null);
                });
    }

    @Override
    public int renewPartitions(String ownerId, List<PartitionLease> leases, Duration ttl) {
        return tx.execute(
                status -> {
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".queue_partitions SET lease_expires_at = now() +"
                                    + " (:ttlMillis * interval '1 millisecond'), updated_at = now()"
                                    + " WHERE namespace_id = :namespaceId AND queue_name = :queueName"
                                    + " AND partition_key = :partitionKey AND owner_id = :ownerId"
                                    + " AND range_id = :rangeId";
                    int renewed = 0;
                    for (PartitionLease lease : leases) {
                        renewed +=
                                jdbc.sql(sql)
                                        .param("ttlMillis", ttl.toMillis())
                                        .param("namespaceId", lease.namespaceId())
                                        .param("queueName", lease.queueName())
                                        .param("partitionKey", lease.partitionKey())
                                        .param("ownerId", ownerId)
                                        .param("rangeId", lease.rangeId())
                                        .update();
                    }
                    return renewed;
                });
    }

    @Override
    public boolean releasePartition(
            UUID namespaceId, String queueName, String partitionKey, String ownerId, long rangeId) {
        return tx.execute(
                status -> {
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".queue_partitions SET owner_id = NULL, lease_expires_at = NULL,"
                                    + " updated_at = now() WHERE namespace_id = :namespaceId"
                                    + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                    + " AND owner_id = :ownerId AND range_id = :rangeId";
                    return jdbc.sql(sql)
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .param("ownerId", ownerId)
                            .param("rangeId", rangeId)
                            .update()
                            > 0;
                });
    }

    @Override
    public void enqueue(MatchingTask task, long rangeId) {
        tx.execute(
                status -> {
                    fence(task.namespaceId(), task.queueName(), task.partitionKey(), rangeId);
                    String existsSql =
                            "SELECT 1 FROM "
                                    + schema
                                    + ".matching_tasks WHERE namespace_id = :namespaceId"
                                    + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                    + " AND task_id = :taskId";
                    boolean exists =
                            jdbc.sql(existsSql)
                                    .param("namespaceId", task.namespaceId())
                                    .param("queueName", task.queueName())
                                    .param("partitionKey", task.partitionKey())
                                    .param("taskId", task.taskId())
                                    .query((rs, rowNum) -> Boolean.TRUE)
                                    .optional()
                                    .isPresent();
                    if (exists) {
                        return null;
                    }
                    String countSql =
                            "SELECT count(*) FROM "
                                    + schema
                                    + ".matching_tasks WHERE namespace_id = :namespaceId"
                                    + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                    + " AND state = 'READY'";
                    long ready =
                            jdbc.sql(countSql)
                                    .param("namespaceId", task.namespaceId())
                                    .param("queueName", task.queueName())
                                    .param("partitionKey", task.partitionKey())
                                    .query((rs, rowNum) -> rs.getLong(1))
                                    .single();
                    if (ready >= readyBacklogCap) {
                        throw new StoreException.ResourceExhausted(
                                "Ready backlog cap reached for partition " + task.partitionKey());
                    }
                    String insertSql =
                            "INSERT INTO "
                                    + schema
                                    + ".matching_tasks (namespace_id, queue_name, partition_key, task_id,"
                                    + " task_kind, routing_key, payload, state, delivery_lease_expires_at,"
                                    + " created_at) VALUES (:namespaceId, :queueName, :partitionKey, :taskId,"
                                    + " :taskKind, :routingKey, CAST(:payload AS jsonb), 'READY', NULL,"
                                    + " :createdAt)"
                                    + " ON CONFLICT (namespace_id, queue_name, partition_key, task_id)"
                                    + " DO NOTHING";
                    jdbc.sql(insertSql)
                            .param("namespaceId", task.namespaceId())
                            .param("queueName", task.queueName())
                            .param("partitionKey", task.partitionKey())
                            .param("taskId", task.taskId())
                            .param("taskKind", task.kind().name())
                            .param("routingKey", task.routingKey())
                            .param("payload", task.payloadJson())
                            .param("createdAt", ts(task.createdAt()))
                            .update();
                    return null;
                });
    }

    @Override
    public List<MatchingTask> pollAny(
            UUID namespaceId,
            String queueName,
            String partitionKey,
            long rangeId,
            Set<MatchingTaskKind> kinds,
            int maxCount,
            Duration deliveryLease) {
        if (maxCount < 1) {
            return List.of();
        }
        Set<MatchingTaskKind> effectiveKinds = kinds == null ? Set.of() : kinds;
        return tx.execute(
                status -> {
                    fence(namespaceId, queueName, partitionKey, rangeId);
                    String selectSql =
                            "SELECT * FROM "
                                    + schema
                                    + ".matching_tasks WHERE namespace_id = :namespaceId"
                                    + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                    + " AND state = 'READY'"
                                    + (effectiveKinds.isEmpty() ? "" : " AND task_kind IN (:taskKinds)")
                                    + " ORDER BY created_at, task_id LIMIT :maxCount"
                                    + " FOR UPDATE SKIP LOCKED";
                    JdbcClient.StatementSpec select =
                            jdbc.sql(selectSql)
                                    .param("namespaceId", namespaceId)
                                    .param("queueName", queueName)
                                    .param("partitionKey", partitionKey)
                                    .param("maxCount", maxCount);
                    if (!effectiveKinds.isEmpty()) {
                        select =
                                select.param(
                                        "taskKinds",
                                        effectiveKinds.stream()
                                                .map(Enum::name)
                                                .toList());
                    }
                    List<MatchingTask> selected =
                            select.query((rs, rowNum) -> mapTask(rs)).list();
                    String updateSql =
                            "UPDATE "
                                    + schema
                                    + ".matching_tasks SET state = 'DISPATCHED',"
                                    + " delivery_lease_expires_at = now()"
                                    + " + (COALESCE((payload->>'deliveryLeaseMs')::bigint, :leaseMillis)"
                                    + " * interval '1 millisecond')"
                                    + " WHERE namespace_id = :namespaceId AND queue_name = :queueName"
                                    + " AND partition_key = :partitionKey AND task_id = :taskId"
                                    + " RETURNING delivery_lease_expires_at";
                    List<MatchingTask> result = new ArrayList<>(selected.size());
                    for (MatchingTask task : selected) {
                        Instant leaseExpiresAt =
                                jdbc.sql(updateSql)
                                        .param("leaseMillis", deliveryLease.toMillis())
                                        .param("namespaceId", namespaceId)
                                        .param("queueName", queueName)
                                        .param("partitionKey", partitionKey)
                                        .param("taskId", task.taskId())
                                        .query((rs, rowNum) -> instant(rs, "delivery_lease_expires_at"))
                                        .single();
                        result.add(
                                new MatchingTask(
                                        task.namespaceId(),
                                        task.queueName(),
                                        task.partitionKey(),
                                        task.taskId(),
                                        task.kind(),
                                        task.routingKey(),
                                        task.payloadJson(),
                                        MatchingTaskState.DISPATCHED,
                                        leaseExpiresAt,
                                        task.createdAt()));
                    }
                    return result;
                });
    }

    @Override
    public boolean ack(
            UUID namespaceId, String queueName, String partitionKey, UUID taskId, long rangeId) {
        return tx.execute(
                status -> {
                    fence(namespaceId, queueName, partitionKey, rangeId);
                    String sql =
                            "DELETE FROM "
                                    + schema
                                    + ".matching_tasks WHERE namespace_id = :namespaceId"
                                    + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                    + " AND task_id = :taskId";
                    return jdbc.sql(sql)
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .param("taskId", taskId)
                            .update()
                            > 0;
                });
    }

    @Override
    public int expireDispatched(
            UUID namespaceId, String queueName, String partitionKey, long rangeId, Instant now) {
        return tx.execute(
                status -> {
                    fence(namespaceId, queueName, partitionKey, rangeId);
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".matching_tasks SET state = 'READY', delivery_lease_expires_at = NULL"
                                    + " WHERE namespace_id = :namespaceId AND queue_name = :queueName"
                                    + " AND partition_key = :partitionKey AND state = 'DISPATCHED'"
                                    + " AND delivery_lease_expires_at <= :now";
                    return jdbc.sql(sql)
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .param("now", ts(now))
                            .update();
                });
    }

    @Override
    public BacklogStats backlogStats(UUID namespaceId, String queueName, String partitionKey) {
        return tx.execute(
                status -> {
                    String sql =
                            "SELECT count(*) FILTER (WHERE state = 'READY') AS ready_count,"
                                    + " count(*) FILTER (WHERE state = 'DISPATCHED') AS dispatched_count,"
                                    + " min(created_at) FILTER (WHERE state = 'READY') AS oldest_ready"
                                    + " FROM "
                                    + schema
                                    + ".matching_tasks WHERE namespace_id = :namespaceId"
                                    + " AND queue_name = :queueName AND partition_key = :partitionKey";
                    return jdbc.sql(sql)
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .query(
                                    (rs, rowNum) ->
                                            new BacklogStats(
                                                    rs.getLong("ready_count"),
                                                    rs.getLong("dispatched_count"),
                                                    instant(rs, "oldest_ready")))
                            .single();
                });
    }

    @Override
    public List<Partition> listPartitions(UUID namespaceId, String queueName) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM "
                                                + schema
                                                + ".queue_partitions WHERE namespace_id = :namespaceId"
                                                + " AND queue_name = :queueName ORDER BY partition_key")
                                .param("namespaceId", namespaceId)
                                .param("queueName", queueName)
                                .query((rs, rowNum) -> mapPartition(rs))
                                .list());
    }

    @Override
    public List<Partition> listAllPartitions() {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT * FROM " + schema
                                                + ".queue_partitions ORDER BY namespace_id, queue_name,"
                                                + " partition_key")
                                .query((rs, rowNum) -> mapPartition(rs))
                                .list());
    }

    @Override
    public int deleteNamespace(UUID namespaceId) {
        return tx.execute(
                status -> {
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".matching_tasks WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    return jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".queue_partitions WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                });
    }

    @Override
    public boolean deletePartition(
            UUID namespaceId, String queueName, String partitionKey, long rangeId) {
        return tx.execute(
                status -> {
                    fence(namespaceId, queueName, partitionKey, rangeId);
                    jdbc.sql(
                                    "DELETE FROM "
                                            + schema
                                            + ".matching_tasks WHERE namespace_id = :namespaceId"
                                            + " AND queue_name = :queueName AND partition_key = :partitionKey")
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .update();
                    return jdbc.sql(
                                    "DELETE FROM "
                                            + schema
                                            + ".queue_partitions WHERE namespace_id = :namespaceId"
                                            + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                            + " AND owner_id IS NOT NULL AND range_id = :rangeId")
                            .param("namespaceId", namespaceId)
                            .param("queueName", queueName)
                            .param("partitionKey", partitionKey)
                            .param("rangeId", rangeId)
                            .update()
                            > 0;
                });
    }

    private void fence(
            UUID namespaceId, String queueName, String partitionKey, long rangeId) {
        Long current =
                jdbc.sql(
                                "SELECT range_id FROM "
                                        + schema
                                        + ".queue_partitions WHERE namespace_id = :namespaceId"
                                        + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                        + " AND owner_id IS NOT NULL FOR UPDATE")
                        .param("namespaceId", namespaceId)
                        .param("queueName", queueName)
                        .param("partitionKey", partitionKey)
                        .query((rs, rowNum) -> rs.getLong(1))
                        .optional()
                        .orElse(null);
        if (current == null || current != rangeId) {
            throw new StoreException.Fenced(
                    "Stale partition range id for "
                            + queueName
                            + "/"
                            + partitionKey
                            + ": "
                            + rangeId
                            + " vs "
                            + current);
        }
    }

    private Partition findPartition(UUID namespaceId, String queueName, String partitionKey) {
        String sql =
                "SELECT * FROM "
                        + schema
                        + ".queue_partitions WHERE namespace_id = :namespaceId"
                        + " AND queue_name = :queueName AND partition_key = :partitionKey";
        return jdbc.sql(sql)
                .param("namespaceId", namespaceId)
                .param("queueName", queueName)
                .param("partitionKey", partitionKey)
                .query((rs, rowNum) -> mapPartition(rs))
                .optional()
                .orElse(null);
    }
}
