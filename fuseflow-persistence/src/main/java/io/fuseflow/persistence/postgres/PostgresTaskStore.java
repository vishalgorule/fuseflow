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
    public void enqueue(MatchingTask task) {
        tx.execute(
                status -> {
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
    public List<MatchingTask> poll(
            UUID namespaceId,
            String queueName,
            String partitionKey,
            int maxCount,
            Duration deliveryLease) {
        if (maxCount < 1) {
            return List.of();
        }
        return tx.execute(
                status -> {
                    String selectSql =
                            "SELECT * FROM "
                                    + schema
                                    + ".matching_tasks WHERE namespace_id = :namespaceId"
                                    + " AND queue_name = :queueName AND partition_key = :partitionKey"
                                    + " AND state = 'READY' ORDER BY created_at, task_id LIMIT :maxCount"
                                    + " FOR UPDATE SKIP LOCKED";
                    List<MatchingTask> selected =
                            jdbc.sql(selectSql)
                                    .param("namespaceId", namespaceId)
                                    .param("queueName", queueName)
                                    .param("partitionKey", partitionKey)
                                    .param("maxCount", maxCount)
                                    .query((rs, rowNum) -> mapTask(rs))
                                    .list();
                    String updateSql =
                            "UPDATE "
                                    + schema
                                    + ".matching_tasks SET state = 'DISPATCHED',"
                                    + " delivery_lease_expires_at = now()"
                                    + " + (:leaseMillis * interval '1 millisecond')"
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
    public boolean ack(UUID namespaceId, String queueName, String partitionKey, UUID taskId) {
        return tx.execute(
                status -> {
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
            UUID namespaceId, String queueName, String partitionKey, Instant now) {
        return tx.execute(
                status -> {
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
