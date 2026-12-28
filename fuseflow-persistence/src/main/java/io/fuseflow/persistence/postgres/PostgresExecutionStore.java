package io.fuseflow.persistence.postgres;

import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.contracts.model.ConflictPolicy;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CreateExecutionResult.CreateOutcome;
import io.fuseflow.persistence.spi.model.ContinuedRun;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ExecutionUpdateResult;
import io.fuseflow.persistence.spi.model.ExistingRunTermination;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardChecksum;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardSnapshot;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskState;
import io.fuseflow.contracts.model.WorkflowStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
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
 * Postgres implementation of {@link ExecutionStore}. One adapter serves one shard-group schema.
 */
public final class PostgresExecutionStore implements ExecutionStore {

    public static final String DEFAULT_SCHEMA = "execution";
    public static final Duration DEFAULT_POLL_LEASE = Duration.ofSeconds(30);

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final String schema;
    private final String metadataSchema;
    private final Duration pollLease;

    public PostgresExecutionStore(DataSource dataSource) {
        this(dataSource, DEFAULT_SCHEMA, PostgresMetadataStore.DEFAULT_SCHEMA, DEFAULT_POLL_LEASE);
    }

    public PostgresExecutionStore(DataSource dataSource, String schema) {
        this(dataSource, schema, PostgresMetadataStore.DEFAULT_SCHEMA, DEFAULT_POLL_LEASE);
    }

    public PostgresExecutionStore(DataSource dataSource, String schema, Duration pollLease) {
        this(dataSource, schema, PostgresMetadataStore.DEFAULT_SCHEMA, pollLease);
    }

    public PostgresExecutionStore(
            DataSource dataSource, String schema, String metadataSchema, Duration pollLease) {
        this.schema = PostgresSupport.schema(schema);
        this.metadataSchema = PostgresSupport.schema(metadataSchema);
        if (pollLease == null || pollLease.isNegative() || pollLease.isZero()) {
            throw new IllegalArgumentException("pollLease must be positive");
        }
        this.pollLease = pollLease;
        this.jdbc = PostgresSupport.jdbcClient(dataSource);
        this.tx = PostgresSupport.transactionTemplate(dataSource);
    }

    private static JdbcClient.StatementSpec bindTask(
            JdbcClient.StatementSpec spec, int shardId, ShardTask task) {
        return spec.param("shardId", shardId)
                .param("taskKind", task.kind().name())
                .param("taskType", task.type())
                .param("namespaceId", task.namespaceId())
                .param("workflowId", task.workflowId())
                .param("runId", task.runId())
                .param("visibilityTime", ts(task.visibilityTime()))
                .param("payload", task.payloadJson())
                .param("state", task.state() == null ? ShardTaskState.READY.name() : task.state().name())
                .param("attempt", task.attempt())
                .param("createdAt", ts(task.createdAt()))
                .param("dedupeKey", task.dedupeKey());
    }

    private static ShardTask withTaskId(ShardTask task, long taskId) {
        return new ShardTask(
                taskId,
                task.shardId(),
                task.kind(),
                task.type(),
                task.namespaceId(),
                task.workflowId(),
                task.runId(),
                task.visibilityTime(),
                task.payloadJson(),
                task.state(),
                task.attempt(),
                task.createdAt(),
                task.dedupeKey());
    }

    private static int eventBytes(HistoryEvent event) {
        int bytes = event.eventType().getBytes(StandardCharsets.UTF_8).length;
        if (event.dataJson() != null) {
            bytes += event.dataJson().getBytes(StandardCharsets.UTF_8).length;
        }
        return bytes;
    }

    private static ShardState mapShardState(ResultSet rs) throws SQLException {
        return new ShardState(
                rs.getInt("shard_id"),
                rs.getLong("range_id"),
                rs.getString("owner_id"),
                instant(rs, "lease_expires_at"),
                instant(rs, "updated_at"));
    }

    private static ExecutionRecord mapExecution(ResultSet rs) throws SQLException {
        int retention = rs.getInt("retention_days");
        Integer retentionValue = rs.wasNull() ? null : retention;
        return new ExecutionRecord(
                rs.getInt("shard_id"),
                uuid(rs, "namespace_id"),
                rs.getString("workflow_id"),
                uuid(rs, "run_id"),
                rs.getString("workflow_type"),
                rs.getString("task_queue"),
                WorkflowStatus.valueOf(rs.getString("status")),
                instant(rs, "start_time"),
                instant(rs, "close_time"),
                instant(rs, "execution_time"),
                rs.getLong("next_event_id"),
                rs.getLong("db_record_version"),
                rs.getString("memo"),
                rs.getString("search_attributes"),
                rs.getString("build_id"),
                rs.getString("parent_workflow_id"),
                rs.getString("root_workflow_id"),
                rs.getString("request_id"),
                retentionValue);
    }

    private static ShardTask mapShardTask(ResultSet rs) throws SQLException {
        return new ShardTask(
                rs.getLong("task_id"),
                rs.getInt("shard_id"),
                ShardTaskKind.valueOf(rs.getString("task_kind")),
                rs.getString("task_type"),
                uuid(rs, "namespace_id"),
                rs.getString("workflow_id"),
                uuid(rs, "run_id"),
                instant(rs, "visibility_time"),
                rs.getString("payload"),
                ShardTaskState.valueOf(rs.getString("state")),
                rs.getInt("attempt"),
                instant(rs, "created_at"),
                rs.getString("dedupe_key"));
    }

    @Override
    public ShardState getShardState(int shardId) {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".shard_states WHERE shard_id = :shardId")
                                .param("shardId", shardId)
                                .query((rs, rowNum) -> mapShardState(rs))
                                .optional()
                                .orElse(null));
    }

    @Override
    public ShardState claimShard(int shardId, String ownerId, Duration ttl) {
        return tx.execute(
                status -> {
                    jdbc.sql(
                                    "INSERT INTO "
                                            + schema
                                            + ".shard_states (shard_id, range_id, updated_at) VALUES"
                                            + " (:shardId, 0, now())"
                                            + " ON CONFLICT (shard_id) DO NOTHING")
                            .param("shardId", shardId)
                            .update();
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".shard_states SET owner_id = :ownerId, range_id = range_id + 1,"
                                    + " lease_expires_at = now() + (:ttlMillis * interval '1 millisecond'),"
                                    + " updated_at = now()"
                                    + " WHERE shard_id = :shardId"
                                    + " AND (owner_id IS NULL OR lease_expires_at <= now())"
                                    + " RETURNING *";
                    return jdbc.sql(sql)
                            .param("ownerId", ownerId)
                            .param("ttlMillis", ttl.toMillis())
                            .param("shardId", shardId)
                            .query((rs, rowNum) -> mapShardState(rs))
                            .optional()
                            .orElse(null);
                });
    }

    @Override
    public int renewShards(String ownerId, List<ShardLease> leases, Duration ttl) {
        return tx.execute(
                status -> {
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".shard_states SET lease_expires_at = now()"
                                    + " + (:ttlMillis * interval '1 millisecond'), updated_at = now()"
                                    + " WHERE shard_id = :shardId AND owner_id = :ownerId"
                                    + " AND range_id = :rangeId";
                    int renewed = 0;
                    for (ShardLease lease : leases) {
                        renewed +=
                                jdbc.sql(sql)
                                        .param("ttlMillis", ttl.toMillis())
                                        .param("shardId", lease.shardId())
                                        .param("ownerId", ownerId)
                                        .param("rangeId", lease.rangeId())
                                        .update();
                    }
                    return renewed;
                });
    }

    @Override
    public boolean releaseShard(int shardId, String ownerId, long rangeId) {
        return tx.execute(
                status -> {
                    String sql =
                            "UPDATE "
                                    + schema
                                    + ".shard_states SET owner_id = NULL, lease_expires_at = NULL,"
                                    + " updated_at = now()"
                                    + " WHERE shard_id = :shardId AND owner_id = :ownerId"
                                    + " AND range_id = :rangeId";
                    return jdbc.sql(sql)
                            .param("shardId", shardId)
                            .param("ownerId", ownerId)
                            .param("rangeId", rangeId)
                            .update()
                            > 0;
                });
    }

    @Override
    public List<ShardState> listShardStates() {
        return tx.execute(
                status ->
                        jdbc.sql("SELECT * FROM " + schema + ".shard_states ORDER BY shard_id")
                                .query((rs, rowNum) -> mapShardState(rs))
                                .list());
    }

    @Override
    public CurrentExecution getCurrentExecution(int shardId, UUID namespaceId, String workflowId) {
        return tx.execute(status -> findCurrent(shardId, namespaceId, workflowId, false));
    }

    @Override
    public ExecutionLoad loadExecution(int shardId, UUID namespaceId, String workflowId, UUID runId) {
        return tx.execute(
                status -> {
                    ExecutionRecord execution = findExecution(shardId, namespaceId, workflowId, runId, false);
                    if (execution == null) {
                        return null;
                    }
                    ExecutionSnapshot snapshot = findLatestSnapshot(shardId, namespaceId, workflowId, runId);
                    long fromEventId = snapshot == null ? 1 : snapshot.snapshotEventId() + 1;
                    List<HistoryEvent> events =
                            readEvents(
                                    shardId,
                                    namespaceId,
                                    workflowId,
                                    runId,
                                    fromEventId,
                                    Long.MAX_VALUE,
                                    Integer.MAX_VALUE);
                    return new ExecutionLoad(execution, snapshot, events);
                });
    }

    @Override
    public CreateExecutionResult createExecution(CreateExecutionRequest request) {
        return tx.execute(
                status -> {
                    fence(request.shardId(), request.rangeId());

                    if (request.requestId() != null) {
                        CreateExecutionResult duplicate = claimRequestId(request);
                        if (duplicate != null) {
                            return duplicate;
                        }
                    }

                    CurrentExecution existing =
                            findCurrent(request.shardId(), request.namespaceId(), request.workflowId(), true);
                    if (existing != null) {
                        ExecutionRecord existingExecution =
                                findExecution(
                                        request.shardId(),
                                        request.namespaceId(),
                                        request.workflowId(),
                                        existing.runId(),
                                        true);
                        if (existingExecution == null) {
                            throw new StoreException.NotFound(
                                    "Current execution row is missing for run " + existing.runId());
                        }
                        boolean open = existing.status() == WorkflowStatus.RUNNING;
                        if (open) {
                            if (request.conflictPolicy() == ConflictPolicy.FAIL) {
                                throw new StoreException.AlreadyExists(
                                        "Workflow already open: " + request.workflowId());
                            }
                            if (request.conflictPolicy() == ConflictPolicy.USE_EXISTING) {
                                return new CreateExecutionResult(
                                        CreateOutcome.EXISTING,
                                        existingExecution.runId(),
                                        existingExecution.nextEventId(),
                                        existingExecution.dbRecordVersion());
                            }
                            // TERMINATE_EXISTING: close the current run in the same transaction.
                            terminateCurrentRun(request, existingExecution);
                        } else {
                            switch (request.reusePolicy()) {
                                case ALLOW_DUPLICATE -> {
                                    // Allowed.
                                }
                                case ALLOW_DUPLICATE_FAILED_ONLY -> {
                                    boolean reuseAllowed =
                                            existing.status() == WorkflowStatus.FAILED
                                                    || existing.status() == WorkflowStatus.TIMED_OUT
                                                    || existing.status() == WorkflowStatus.CANCELED
                                                    || existing.status() == WorkflowStatus.TERMINATED;
                                    if (!reuseAllowed) {
                                        throw new StoreException.AlreadyExists(
                                                "Duplicate workflow rejected by reuse policy: " + request.workflowId());
                                    }
                                }
                                case REJECT_DUPLICATE -> throw new StoreException.AlreadyExists(
                                        "Duplicate workflow rejected by reuse policy: " + request.workflowId());
                            }
                        }
                    }

                    long nextEventId = validateContiguousEvents(1, request.events());

                    String insertExecution =
                            "INSERT INTO "
                                    + schema
                                    + ".executions (shard_id, namespace_id, workflow_id, run_id, workflow_type,"
                                    + " task_queue, status, start_time, next_event_id, db_record_version, memo,"
                                    + " search_attributes, build_id, parent_workflow_id, root_workflow_id,"
                                    + " request_id, retention_days)"
                                    + " VALUES (:shardId, :namespaceId, :workflowId, :runId, :workflowType,"
                                    + " :taskQueue, 'RUNNING', :startTime, :nextEventId, 0,"
                                    + " CAST(:memo AS jsonb), CAST(:searchAttributes AS jsonb), :buildId,"
                                    + " :parentWorkflowId, :rootWorkflowId, :requestId, :retentionDays)";
                    jdbc.sql(insertExecution)
                            .param("shardId", request.shardId())
                            .param("namespaceId", request.namespaceId())
                            .param("workflowId", request.workflowId())
                            .param("runId", request.runId())
                            .param("workflowType", request.workflowType())
                            .param("taskQueue", request.taskQueue())
                            .param("startTime", ts(request.startTime()))
                            .param("nextEventId", nextEventId)
                            .param("memo", request.memoJson())
                            .param("searchAttributes", request.searchAttributesJson())
                            .param("buildId", request.buildId())
                            .param("parentWorkflowId", request.parentWorkflowId())
                            .param("rootWorkflowId", request.rootWorkflowId())
                            .param("requestId", request.requestId())
                            .param("retentionDays", request.retentionDays(), Types.INTEGER)
                            .update();

                    String upsertCurrent =
                            "INSERT INTO "
                                    + schema
                                    + ".current_executions (shard_id, namespace_id, workflow_id, run_id, status,"
                                    + " db_record_version, updated_at)"
                                    + " VALUES (:shardId, :namespaceId, :workflowId, :runId, 'RUNNING', 0, now())"
                                    + " ON CONFLICT (shard_id, namespace_id, workflow_id) DO UPDATE SET"
                                    + " run_id = EXCLUDED.run_id, status = EXCLUDED.status,"
                                    + " db_record_version = 0, updated_at = now()";
                    jdbc.sql(upsertCurrent)
                            .param("shardId", request.shardId())
                            .param("namespaceId", request.namespaceId())
                            .param("workflowId", request.workflowId())
                            .param("runId", request.runId())
                            .update();

                    insertEvents(
                            request.shardId(),
                            request.namespaceId(),
                            request.workflowId(),
                            request.runId(),
                            request.events());
                    insertTasks(request.shardId(), request.tasks());
                    return new CreateExecutionResult(CreateOutcome.CREATED, request.runId(), nextEventId, 0L);
                });
    }

    @Override
    public ExecutionUpdateResult updateExecution(ExecutionUpdateRequest request) {
        return tx.execute(
                status -> {
                    fence(request.shardId(), request.rangeId());

                    String selectSql =
                            "SELECT next_event_id, db_record_version, status, close_time FROM "
                                    + schema
                                    + ".executions WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                                    + " AND workflow_id = :workflowId AND run_id = :runId FOR UPDATE";
                    RowState row =
                            jdbc.sql(selectSql)
                                    .param("shardId", request.shardId())
                                    .param("namespaceId", request.namespaceId())
                                    .param("workflowId", request.workflowId())
                                    .param("runId", request.runId())
                                    .query(
                                            (rs, rowNum) ->
                                                    new RowState(
                                                            rs.getLong("next_event_id"),
                                                            rs.getLong("db_record_version"),
                                                            WorkflowStatus.valueOf(rs.getString("status")),
                                                            instant(rs, "close_time")))
                                    .optional()
                                    .orElseThrow(
                                            () ->
                                                    new StoreException.NotFound(
                                                            "Execution not found: "
                                                                    + request.namespaceId()
                                                                    + "/"
                                                                    + request.workflowId()
                                                                    + "/"
                                                                    + request.runId()));
                    if (row.nextEventId() != request.expectedNextEventId()
                            || row.recordVersion() != request.expectedRecordVersion()) {
                        throw new StoreException.Conflict(
                                "Execution version mismatch: expected next_event_id="
                                        + request.expectedNextEventId()
                                        + " record_version="
                                        + request.expectedRecordVersion()
                                        + " but found next_event_id="
                                        + row.nextEventId()
                                        + " record_version="
                                        + row.recordVersion());
                    }

                    long newNextEventId = validateContiguousEvents(row.nextEventId(), request.events());
                    WorkflowStatus newStatus =
                            request.closeStatus() == null ? row.status() : request.closeStatus();
                    Instant newCloseTime =
                            request.closeTime() == null ? row.closeTime() : request.closeTime();
                    if (request.closeStatus() != null && newCloseTime == null) {
                        newCloseTime = Instant.now();
                    }
                    long newRecordVersion = row.recordVersion() + 1;

                    String updateSql =
                            "UPDATE "
                                    + schema
                                    + ".executions SET next_event_id = :nextEventId,"
                                    + " db_record_version = :recordVersion, status = :status,"
                                    + " close_time = :closeTime,"
                                    + " search_attributes = COALESCE(CAST(:searchAttributes AS jsonb),"
                                    + " search_attributes),"
                                    + " retention_days = COALESCE(:retentionDays, retention_days),"
                                    + " build_id = COALESCE(:buildId, build_id)"
                                    + " WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                                    + " AND workflow_id = :workflowId AND run_id = :runId";
                    jdbc.sql(updateSql)
                            .param("nextEventId", newNextEventId)
                            .param("recordVersion", newRecordVersion)
                            .param("status", newStatus.name())
                            .param("closeTime", ts(newCloseTime))
                            .param("searchAttributes", request.searchAttributesJson(), Types.VARCHAR)
                            .param("retentionDays", request.retentionDays(), Types.INTEGER)
                            .param("buildId", request.buildId(), Types.VARCHAR)
                            .param("shardId", request.shardId())
                            .param("namespaceId", request.namespaceId())
                            .param("workflowId", request.workflowId())
                            .param("runId", request.runId())
                            .update();

                    String updateCurrent =
                            "UPDATE "
                                    + schema
                                    + ".current_executions SET status = :status,"
                                    + " db_record_version = db_record_version + 1, updated_at = now()"
                                    + " WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                                    + " AND workflow_id = :workflowId AND run_id = :runId";
                    jdbc.sql(updateCurrent)
                            .param("status", newStatus.name())
                            .param("shardId", request.shardId())
                            .param("namespaceId", request.namespaceId())
                            .param("workflowId", request.workflowId())
                            .param("runId", request.runId())
                            .update();

                    insertEvents(
                            request.shardId(),
                            request.namespaceId(),
                            request.workflowId(),
                            request.runId(),
                            request.events());

                    if (request.snapshot() != null) {
                        insertSnapshot(
                                request.shardId(),
                                request.namespaceId(),
                                request.workflowId(),
                                request.runId(),
                                request.snapshot());
                    }

                    insertTasks(request.shardId(), request.tasks());

                    if (request.continuedRun() != null) {
                        insertContinuedRun(request.continuedRun());
                    }
                    return new ExecutionUpdateResult(newNextEventId, newRecordVersion);
                });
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
        if (maxBytes < 1) {
            throw new StoreException.InvalidArgument("maxBytes must be at least 1");
        }
        return tx.execute(
                status ->
                        readEvents(shardId, namespaceId, workflowId, runId, fromEventId, toEventId, maxBytes));
    }

    @Override
    public List<ShardTask> appendShardTasks(int shardId, List<ShardTask> tasks) {
        return tx.execute(status -> insertTasks(shardId, tasks));
    }

    @Override
    public List<ShardTask> pollShardTasks(
            int shardId, Set<ShardTaskKind> kinds, Instant now, int limit) {
        if (kinds == null || kinds.isEmpty() || limit < 1) {
            return List.of();
        }
        return tx.execute(
                status -> {
                    List<ShardTaskKind> kindList = List.copyOf(kinds);
                    StringBuilder placeholders = new StringBuilder();
                    for (int i = 0; i < kindList.size(); i++) {
                        if (i > 0) {
                            placeholders.append(", ");
                        }
                        placeholders.append(":kind").append(i);
                    }
                    String sql =
                            "SELECT * FROM "
                                    + schema
                                    + ".shard_tasks WHERE shard_id = :shardId AND state = 'READY'"
                                    + " AND visibility_time <= :now AND task_kind IN ("
                                    + placeholders
                                    + ") ORDER BY task_id LIMIT :limit FOR UPDATE SKIP LOCKED";
                    JdbcClient.StatementSpec select =
                            jdbc.sql(sql).param("shardId", shardId).param("now", ts(now)).param("limit", limit);
                    for (int i = 0; i < kindList.size(); i++) {
                        select = select.param("kind" + i, kindList.get(i).name());
                    }
                    List<ShardTask> claimed = select.query((rs, rowNum) -> mapShardTask(rs)).list();
                    Instant leaseUntil = now.plus(pollLease);
                    String updateSql =
                            "UPDATE "
                                    + schema
                                    + ".shard_tasks SET attempt = attempt + 1, visibility_time = :visibilityTime"
                                    + " WHERE shard_id = :shardId AND task_id = :taskId";
                    List<ShardTask> result = new ArrayList<>(claimed.size());
                    for (ShardTask task : claimed) {
                        jdbc.sql(updateSql)
                                .param("visibilityTime", ts(leaseUntil))
                                .param("shardId", shardId)
                                .param("taskId", task.taskId())
                                .update();
                        result.add(
                                new ShardTask(
                                        task.taskId(),
                                        task.shardId(),
                                        task.kind(),
                                        task.type(),
                                        task.namespaceId(),
                                        task.workflowId(),
                                        task.runId(),
                                        leaseUntil,
                                        task.payloadJson(),
                                        task.state(),
                                        task.attempt() + 1,
                                        task.createdAt(),
                                        task.dedupeKey()));
                    }
                    return result;
                });
    }

    @Override
    public void completeShardTask(int shardId, long taskId, Instant retryAt) {
        tx.execute(
                status -> {
                    String sql =
                            retryAt == null
                                    ? "UPDATE "
                                      + schema
                                      + ".shard_tasks SET state = 'DONE'"
                                      + " WHERE shard_id = :shardId AND task_id = :taskId"
                                    : "UPDATE "
                                      + schema
                                      + ".shard_tasks SET state = 'READY', visibility_time = :retryAt"
                                      + " WHERE shard_id = :shardId AND task_id = :taskId";
                    JdbcClient.StatementSpec update =
                            jdbc.sql(sql).param("shardId", shardId).param("taskId", taskId);
                    if (retryAt != null) {
                        update = update.param("retryAt", ts(retryAt));
                    }
                    update.update();
                    return null;
                });
    }

    @Override
    public void failShardTask(int shardId, long taskId) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "UPDATE "
                                            + schema
                                            + ".shard_tasks SET state = 'FAILED'"
                                            + " WHERE shard_id = :shardId AND task_id = :taskId")
                            .param("shardId", shardId)
                            .param("taskId", taskId)
                            .update();
                    return null;
                });
    }

    @Override
    public int deleteExecutionData(
            int shardId, UUID namespaceId, String workflowId, UUID runId, Long upToEventId) {
        return tx.execute(
                status -> {
                    int deletedEvents;
                    if (upToEventId == null) {
                        deletedEvents =
                                jdbc.sql(
                                                "DELETE FROM "
                                                        + schema
                                                        + ".history_events WHERE shard_id = :shardId"
                                                        + " AND namespace_id = :namespaceId"
                                                        + " AND workflow_id = :workflowId"
                                                        + " AND run_id = :runId")
                                        .param("shardId", shardId)
                                        .param("namespaceId", namespaceId)
                                        .param("workflowId", workflowId)
                                        .param("runId", runId)
                                        .update();
                        jdbc.sql(
                                        "DELETE FROM "
                                                + schema
                                                + ".execution_snapshots WHERE shard_id = :shardId"
                                                + " AND namespace_id = :namespaceId AND workflow_id = :workflowId"
                                                + " AND run_id = :runId")
                                .param("shardId", shardId)
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("runId", runId)
                                .update();
                        jdbc.sql(
                                        "DELETE FROM "
                                                + schema
                                                + ".executions WHERE shard_id = :shardId"
                                                + " AND namespace_id = :namespaceId AND workflow_id = :workflowId"
                                                + " AND run_id = :runId")
                                .param("shardId", shardId)
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("runId", runId)
                                .update();
                        jdbc.sql(
                                        "DELETE FROM "
                                                + schema
                                                + ".current_executions WHERE shard_id = :shardId"
                                                + " AND namespace_id = :namespaceId AND workflow_id = :workflowId"
                                                + " AND run_id = :runId")
                                .param("shardId", shardId)
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("runId", runId)
                                .update();
                        jdbc.sql(
                                        "DELETE FROM "
                                                + schema
                                                + ".shard_tasks WHERE shard_id = :shardId AND run_id = :runId"
                                                + " AND state IN ('DONE', 'FAILED')")
                                .param("shardId", shardId)
                                .param("runId", runId)
                                .update();
                        jdbc.sql(
                                        "DELETE FROM "
                                                + metadataSchema
                                                + ".request_id_records WHERE namespace_id = :namespaceId"
                                                + " AND workflow_id = :workflowId AND run_id = :runId")
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("runId", runId)
                                .update();
                    } else {
                        deletedEvents =
                                jdbc.sql(
                                                "DELETE FROM "
                                                        + schema
                                                        + ".history_events WHERE shard_id = :shardId"
                                                        + " AND namespace_id = :namespaceId"
                                                        + " AND workflow_id = :workflowId"
                                                        + " AND run_id = :runId"
                                                        + " AND event_id <= :upToEventId")
                                        .param("shardId", shardId)
                                        .param("namespaceId", namespaceId)
                                        .param("workflowId", workflowId)
                                        .param("runId", runId)
                                        .param("upToEventId", upToEventId)
                                        .update();
                        jdbc.sql(
                                        "DELETE FROM "
                                                + schema
                                                + ".execution_snapshots WHERE shard_id = :shardId"
                                                + " AND namespace_id = :namespaceId AND workflow_id = :workflowId"
                                                + " AND run_id = :runId AND snapshot_event_id <= :upToEventId")
                                .param("shardId", shardId)
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("runId", runId)
                                .param("upToEventId", upToEventId)
                                .update();
                    }
                    return deletedEvents;
                });
    }

    @Override
    public ShardSnapshot exportShard(int shardId) {
        return tx.execute(
                status -> {
                    ShardState shardState =
                            jdbc.sql(
                                            "SELECT * FROM "
                                                    + schema
                                                    + ".shard_states WHERE shard_id = :shardId")
                                    .param("shardId", shardId)
                                    .query((rs, rowNum) -> mapShardState(rs))
                                    .optional()
                                    .orElse(null);
                    List<CurrentExecution> currents =
                            jdbc.sql(
                                            "SELECT * FROM "
                                                    + schema
                                                    + ".current_executions WHERE shard_id = :shardId"
                                                    + " ORDER BY namespace_id, workflow_id")
                                    .param("shardId", shardId)
                                    .query(
                                            (rs, rowNum) ->
                                                    new CurrentExecution(
                                                            rs.getInt("shard_id"),
                                                            uuid(rs, "namespace_id"),
                                                            rs.getString("workflow_id"),
                                                            uuid(rs, "run_id"),
                                                            WorkflowStatus.valueOf(
                                                                    rs.getString("status")),
                                                            rs.getLong("db_record_version"),
                                                            instant(rs, "updated_at")))
                                    .list();
                    List<ExecutionRecord> executions =
                            jdbc.sql(
                                            "SELECT * FROM "
                                                    + schema
                                                    + ".executions WHERE shard_id = :shardId"
                                                    + " ORDER BY namespace_id, workflow_id, run_id")
                                    .param("shardId", shardId)
                                    .query((rs, rowNum) -> mapExecution(rs))
                                    .list();
                    List<ShardSnapshot.HistoryRow> events =
                            jdbc.sql(
                                            "SELECT namespace_id, workflow_id, run_id, event_id,"
                                                    + " event_time, event_type, data FROM "
                                                    + schema
                                                    + ".history_events WHERE shard_id = :shardId"
                                                    + " ORDER BY namespace_id, workflow_id, run_id,"
                                                    + " event_id")
                                    .param("shardId", shardId)
                                    .query(
                                            (rs, rowNum) ->
                                                    new ShardSnapshot.HistoryRow(
                                                            uuid(rs, "namespace_id"),
                                                            rs.getString("workflow_id"),
                                                            uuid(rs, "run_id"),
                                                            new HistoryEvent(
                                                                    rs.getLong("event_id"),
                                                                    instant(rs, "event_time"),
                                                                    rs.getString("event_type"),
                                                                    rs.getString("data"))))
                                    .list();
                    List<ShardSnapshot.SnapshotRow> snapshots =
                            jdbc.sql(
                                            "SELECT namespace_id, workflow_id, run_id, snapshot_event_id,"
                                                    + " state, created_at FROM "
                                                    + schema
                                                    + ".execution_snapshots WHERE shard_id = :shardId"
                                                    + " ORDER BY namespace_id, workflow_id, run_id,"
                                                    + " snapshot_event_id")
                                    .param("shardId", shardId)
                                    .query(
                                            (rs, rowNum) ->
                                                    new ShardSnapshot.SnapshotRow(
                                                            uuid(rs, "namespace_id"),
                                                            rs.getString("workflow_id"),
                                                            uuid(rs, "run_id"),
                                                            new ExecutionSnapshot(
                                                                    rs.getLong("snapshot_event_id"),
                                                                    rs.getString("state"),
                                                                    instant(rs, "created_at"))))
                                    .list();
                    List<ShardTask> tasks =
                            jdbc.sql(
                                            "SELECT * FROM "
                                                    + schema
                                                    + ".shard_tasks WHERE shard_id = :shardId"
                                                    + " ORDER BY task_id")
                                    .param("shardId", shardId)
                                    .query((rs, rowNum) -> mapShardTask(rs))
                                    .list();
                    List<RequestIdRecord> requestIds =
                            jdbc.sql(
                                            "SELECT r.* FROM "
                                                    + metadataSchema
                                                    + ".request_id_records r WHERE EXISTS (SELECT 1 FROM "
                                                    + schema
                                                    + ".executions e WHERE e.shard_id = :shardId"
                                                    + " AND e.namespace_id = r.namespace_id"
                                                    + " AND e.workflow_id = r.workflow_id)"
                                                    + " ORDER BY r.namespace_id, r.workflow_id,"
                                                    + " r.request_id")
                                    .param("shardId", shardId)
                                    .query(
                                            (rs, rowNum) ->
                                                    new RequestIdRecord(
                                                            uuid(rs, "namespace_id"),
                                                            rs.getString("workflow_id"),
                                                            rs.getString("request_id"),
                                                            uuid(rs, "run_id"),
                                                            instant(rs, "created_at")))
                                    .list();
                    return new ShardSnapshot(
                            shardId,
                            shardState,
                            currents,
                            executions,
                            events,
                            snapshots,
                            requestIds,
                            tasks);
                });
    }

    @Override
    public void importShard(ShardSnapshot snapshot) {
        if (snapshot == null) {
            throw new StoreException.InvalidArgument("Shard snapshot is required");
        }
        int shardId = snapshot.shardId();
        tx.execute(
                status -> {
                    deleteShardRows(shardId);
                    if (snapshot.shardState() != null) {
                        ShardState state = snapshot.shardState();
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".shard_states (shard_id, range_id, owner_id,"
                                                + " lease_expires_at, updated_at) VALUES"
                                                + " (:shardId, :rangeId, :ownerId, :leaseExpiresAt,"
                                                + " :updatedAt)")
                                .param("shardId", shardId)
                                .param("rangeId", state.rangeId())
                                .param("ownerId", state.ownerId())
                                .param("leaseExpiresAt", ts(state.leaseExpiresAt()))
                                .param("updatedAt", ts(state.updatedAt()))
                                .update();
                    }
                    for (CurrentExecution row : snapshot.currentExecutions()) {
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".current_executions (shard_id, namespace_id,"
                                                + " workflow_id, run_id, status, db_record_version,"
                                                + " updated_at) VALUES (:shardId, :namespaceId,"
                                                + " :workflowId, :runId, :status, :recordVersion,"
                                                + " :updatedAt)")
                                .param("shardId", shardId)
                                .param("namespaceId", row.namespaceId())
                                .param("workflowId", row.workflowId())
                                .param("runId", row.runId())
                                .param("status", row.status().name())
                                .param("recordVersion", row.dbRecordVersion())
                                .param("updatedAt", ts(row.updatedAt()))
                                .update();
                    }
                    for (ExecutionRecord row : snapshot.executions()) {
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".executions (shard_id, namespace_id,"
                                                + " workflow_id, run_id, workflow_type, task_queue,"
                                                + " status, start_time, close_time, execution_time,"
                                                + " next_event_id, db_record_version, memo,"
                                                + " search_attributes, build_id, parent_workflow_id,"
                                                + " root_workflow_id, request_id, retention_days) VALUES"
                                                + " (:shardId, :namespaceId, :workflowId, :runId,"
                                                + " :workflowType, :taskQueue, :status, :startTime,"
                                                + " :closeTime, :executionTime, :nextEventId,"
                                                + " :recordVersion, CAST(:memo AS jsonb),"
                                                + " CAST(:searchAttributes AS jsonb), :buildId,"
                                                + " :parentWorkflowId, :rootWorkflowId, :requestId,"
                                                + " :retentionDays)")
                                .param("shardId", shardId)
                                .param("namespaceId", row.namespaceId())
                                .param("workflowId", row.workflowId())
                                .param("runId", row.runId())
                                .param("workflowType", row.workflowType())
                                .param("taskQueue", row.taskQueue())
                                .param("status", row.status().name())
                                .param("startTime", ts(row.startTime()))
                                .param("closeTime", ts(row.closeTime()))
                                .param("executionTime", ts(row.executionTime()))
                                .param("nextEventId", row.nextEventId())
                                .param("recordVersion", row.dbRecordVersion())
                                .param("memo", row.memoJson(), Types.VARCHAR)
                                .param("searchAttributes", row.searchAttributesJson(), Types.VARCHAR)
                                .param("buildId", row.buildId())
                                .param("parentWorkflowId", row.parentWorkflowId())
                                .param("rootWorkflowId", row.rootWorkflowId())
                                .param("requestId", row.requestId())
                                .param("retentionDays", row.retentionDays(), Types.INTEGER)
                                .update();
                    }
                    for (ShardSnapshot.HistoryRow row : snapshot.historyEvents()) {
                        HistoryEvent event = row.event();
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".history_events (shard_id, namespace_id,"
                                                + " workflow_id, run_id, event_id, event_time,"
                                                + " event_type, data) VALUES (:shardId,"
                                                + " :namespaceId, :workflowId, :runId, :eventId,"
                                                + " :eventTime, :eventType, CAST(:data AS jsonb))")
                                .param("shardId", shardId)
                                .param("namespaceId", row.namespaceId())
                                .param("workflowId", row.workflowId())
                                .param("runId", row.runId())
                                .param("eventId", event.eventId())
                                .param("eventTime", ts(event.eventTime()))
                                .param("eventType", event.eventType())
                                .param("data", event.dataJson(), Types.VARCHAR)
                                .update();
                    }
                    for (ShardSnapshot.SnapshotRow row : snapshot.snapshots()) {
                        ExecutionSnapshot item = row.snapshot();
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".execution_snapshots (shard_id,"
                                                + " namespace_id, workflow_id, run_id,"
                                                + " snapshot_event_id, state, created_at) VALUES"
                                                + " (:shardId, :namespaceId, :workflowId, :runId,"
                                                + " :snapshotEventId, CAST(:state AS jsonb), :createdAt)")
                                .param("shardId", shardId)
                                .param("namespaceId", row.namespaceId())
                                .param("workflowId", row.workflowId())
                                .param("runId", row.runId())
                                .param("snapshotEventId", item.snapshotEventId())
                                .param("state", item.stateJson())
                                .param(
                                        "createdAt",
                                        ts(item.createdAt() == null ? Instant.now() : item.createdAt()))
                                .update();
                    }
                    for (RequestIdRecord row : snapshot.requestIds()) {
                        jdbc.sql(
                                        "INSERT INTO "
                                                + metadataSchema
                                                + ".request_id_records (namespace_id, workflow_id,"
                                                + " request_id, run_id, created_at) VALUES"
                                                + " (:namespaceId, :workflowId, :requestId, :runId,"
                                                + " :createdAt) ON CONFLICT (namespace_id, workflow_id,"
                                                + " request_id) DO NOTHING")
                                .param("namespaceId", row.namespaceId())
                                .param("workflowId", row.workflowId())
                                .param("requestId", row.requestId())
                                .param("runId", row.runId())
                                .param("createdAt", ts(row.createdAt()))
                                .update();
                    }
                    for (ShardTask task : snapshot.shardTasks()) {
                        jdbc.sql(
                                        "INSERT INTO "
                                                + schema
                                                + ".shard_tasks (shard_id, task_id, task_kind,"
                                                + " task_type, namespace_id, workflow_id, run_id,"
                                                + " visibility_time, payload, state, attempt,"
                                                + " created_at, dedupe_key) VALUES (:shardId,"
                                                + " :taskId, :taskKind, :taskType, :namespaceId,"
                                                + " :workflowId, :runId, :visibilityTime,"
                                                + " CAST(:payload AS jsonb), :state, :attempt,"
                                                + " :createdAt, :dedupeKey)")
                                .param("shardId", shardId)
                                .param("taskId", task.taskId())
                                .param("taskKind", task.kind().name())
                                .param("taskType", task.type())
                                .param("namespaceId", task.namespaceId())
                                .param("workflowId", task.workflowId())
                                .param("runId", task.runId())
                                .param("visibilityTime", ts(task.visibilityTime()))
                                .param("payload", task.payloadJson(), Types.VARCHAR)
                                .param(
                                        "state",
                                        task.state() == null
                                                ? ShardTaskState.READY.name()
                                                : task.state().name())
                                .param("attempt", task.attempt())
                                .param("createdAt", ts(task.createdAt()))
                                .param("dedupeKey", task.dedupeKey())
                                .update();
                    }
                    if (!snapshot.shardTasks().isEmpty()) {
                        jdbc.sql(
                                        "SELECT setval(pg_get_serial_sequence('"
                                                + schema
                                                + ".shard_tasks', 'task_id'),"
                                                + " COALESCE((SELECT MAX(task_id) FROM "
                                                + schema
                                                + ".shard_tasks), 0) + 1, false)")
                                .query((rs, rowNum) -> 1)
                                .single();
                    }
                    return null;
                });
    }

    @Override
    public ShardChecksum checksumShard(int shardId) {
        return exportShard(shardId).checksum();
    }

    @Override
    public void deleteShardData(int shardId) {
        tx.execute(
                status -> {
                    deleteShardRows(shardId);
                    return null;
                });
    }

    @Override
    public ShardState fenceShard(int shardId) {
        return tx.execute(
                status -> {
                    jdbc.sql(
                                    "INSERT INTO "
                                            + schema
                                            + ".shard_states (shard_id, range_id, updated_at) VALUES"
                                            + " (:shardId, 0, now()) ON CONFLICT (shard_id) DO NOTHING")
                            .param("shardId", shardId)
                            .update();
                    return jdbc.sql(
                                    "UPDATE "
                                            + schema
                                            + ".shard_states SET range_id = range_id + 1,"
                                            + " owner_id = NULL, lease_expires_at = NULL,"
                                            + " updated_at = now() WHERE shard_id = :shardId"
                                            + " RETURNING *")
                            .param("shardId", shardId)
                            .query((rs, rowNum) -> mapShardState(rs))
                            .single();
                });
    }

    @Override
    public ShardState raiseShardRange(int shardId, long minRangeId) {
        return tx.execute(
                status -> {
                    jdbc.sql(
                                    "INSERT INTO "
                                            + schema
                                            + ".shard_states (shard_id, range_id, updated_at) VALUES"
                                            + " (:shardId, 0, now()) ON CONFLICT (shard_id) DO NOTHING")
                            .param("shardId", shardId)
                            .update();
                    return jdbc.sql(
                                    "UPDATE "
                                            + schema
                                            + ".shard_states SET range_id = GREATEST(range_id + 1,"
                                            + " :minRangeId), owner_id = NULL, lease_expires_at = NULL,"
                                            + " updated_at = now() WHERE shard_id = :shardId RETURNING *")
                            .param("minRangeId", minRangeId)
                            .param("shardId", shardId)
                            .query((rs, rowNum) -> mapShardState(rs))
                            .single();
                });
    }

    @Override
    public boolean releaseOwnedShard(int shardId) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "UPDATE "
                                                + schema
                                                + ".shard_states SET owner_id = NULL,"
                                                + " lease_expires_at = NULL, updated_at = now()"
                                                + " WHERE shard_id = :shardId AND owner_id IS NOT NULL")
                                .param("shardId", shardId)
                                .update()
                                > 0);
    }

    private void deleteShardRows(int shardId) {
        jdbc.sql(
                        "DELETE FROM "
                                + metadataSchema
                                + ".request_id_records r WHERE EXISTS (SELECT 1 FROM "
                                + schema
                                + ".executions e WHERE e.shard_id = :shardId"
                                + " AND e.namespace_id = r.namespace_id"
                                + " AND e.workflow_id = r.workflow_id)")
                .param("shardId", shardId)
                .update();
        for (String table :
                List.of(
                        "shard_tasks",
                        "execution_snapshots",
                        "history_events",
                        "executions",
                        "current_executions",
                        "shard_states")) {
            jdbc.sql("DELETE FROM " + schema + "." + table + " WHERE shard_id = :shardId")
                    .param("shardId", shardId)
                    .update();
        }
    }

    private void fence(int shardId, long rangeId) {
        Long currentRangeId =
                jdbc.sql(
                                "SELECT range_id FROM "
                                        + schema
                                        + ".shard_states WHERE shard_id = :shardId FOR UPDATE")
                        .param("shardId", shardId)
                        .query((rs, rowNum) -> rs.getLong(1))
                        .optional()
                        .orElse(null);
        if (currentRangeId == null) {
            throw new StoreException.Fenced("Shard has no state row: " + shardId);
        }
        if (currentRangeId != rangeId) {
            throw new StoreException.Fenced(
                    "Stale shard range id for shard " + shardId + ": " + rangeId + " vs " + currentRangeId);
        }
        int updated =
                jdbc.sql(
                                "UPDATE "
                                        + schema
                                        + ".shard_states SET updated_at = now()"
                                        + " WHERE shard_id = :shardId AND owner_id IS NOT NULL"
                                        + " AND range_id = :rangeId")
                        .param("shardId", shardId)
                        .param("rangeId", rangeId)
                        .update();
        if (updated == 0) {
            throw new StoreException.Fenced("Shard is not owned at range id " + rangeId);
        }
    }

    private void insertContinuedRun(ContinuedRun run) {
        long nextEventId = validateContiguousEvents(1, run.events());
        String insertExecution =
                "INSERT INTO "
                        + schema
                        + ".executions (shard_id, namespace_id, workflow_id, run_id, workflow_type,"
                        + " task_queue, status, start_time, next_event_id, db_record_version, memo,"
                        + " search_attributes, build_id, parent_workflow_id, root_workflow_id,"
                        + " request_id, retention_days)"
                        + " VALUES (:shardId, :namespaceId, :workflowId, :runId, :workflowType,"
                        + " :taskQueue, 'RUNNING', :startTime, :nextEventId, 0,"
                        + " CAST(:memo AS jsonb), CAST(:searchAttributes AS jsonb), :buildId,"
                        + " :parentWorkflowId, :rootWorkflowId, NULL, :retentionDays)";
        jdbc.sql(insertExecution)
                .param("shardId", run.shardId())
                .param("namespaceId", run.namespaceId())
                .param("workflowId", run.workflowId())
                .param("runId", run.runId())
                .param("workflowType", run.workflowType())
                .param("taskQueue", run.taskQueue())
                .param("startTime", ts(run.startTime()))
                .param("nextEventId", nextEventId)
                .param("memo", run.memoJson())
                .param("searchAttributes", run.searchAttributesJson())
                .param("buildId", run.buildId())
                .param("parentWorkflowId", run.parentWorkflowId())
                .param("rootWorkflowId", run.rootWorkflowId())
                .param("retentionDays", run.retentionDays(), Types.INTEGER)
                .update();
        String upsertCurrent =
                "UPDATE "
                        + schema
                        + ".current_executions SET run_id = :runId, status = 'RUNNING',"
                        + " db_record_version = 0, updated_at = now()"
                        + " WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                        + " AND workflow_id = :workflowId";
        jdbc.sql(upsertCurrent)
                .param("runId", run.runId())
                .param("shardId", run.shardId())
                .param("namespaceId", run.namespaceId())
                .param("workflowId", run.workflowId())
                .update();
        insertEvents(
                run.shardId(), run.namespaceId(), run.workflowId(), run.runId(), run.events());
        insertTasks(run.shardId(), run.tasks());
    }

    /**
     * Claims the request ID inside the create transaction. Returns null when this run owns the
     * record, or the existing run when an active record points to a live execution.
     */
    private CreateExecutionResult claimRequestId(CreateExecutionRequest request) {
        String claimSql =
                "INSERT INTO "
                        + metadataSchema
                        + ".request_id_records (namespace_id, workflow_id, request_id, run_id,"
                        + " created_at)"
                        + " VALUES (:namespaceId, :workflowId, :requestId, :runId, :createdAt)"
                        + " ON CONFLICT (namespace_id, workflow_id, request_id) DO NOTHING"
                        + " RETURNING run_id";
        for (int attempt = 0; attempt < 3; attempt++) {
            UUID claimed =
                    jdbc.sql(claimSql)
                            .param("namespaceId", request.namespaceId())
                            .param("workflowId", request.workflowId())
                            .param("requestId", request.requestId())
                            .param("runId", request.runId())
                            .param("createdAt", ts(request.startTime()))
                            .query((rs, rowNum) -> uuid(rs, "run_id"))
                            .optional()
                            .orElse(null);
            if (request.runId().equals(claimed)) {
                return null;
            }
            ExistingRequestId existing = findRequestIdRecord(request);
            if (existing == null) {
                continue;
            }
            ExecutionRecord execution =
                    findExecution(
                            request.shardId(),
                            request.namespaceId(),
                            request.workflowId(),
                            existing.runId(),
                            true);
            if (execution == null) {
                deleteRequestIdRecord(request, existing.runId());
                continue;
            }
            return new CreateExecutionResult(
                    CreateOutcome.EXISTING,
                    execution.runId(),
                    execution.nextEventId(),
                    execution.dbRecordVersion());
        }
        throw new StoreException.Conflict("Could not claim request ID: " + request.requestId());
    }

    private ExistingRequestId findRequestIdRecord(CreateExecutionRequest request) {
        return jdbc.sql(
                        "SELECT run_id FROM "
                                + metadataSchema
                                + ".request_id_records WHERE namespace_id = :namespaceId"
                                + " AND workflow_id = :workflowId AND request_id = :requestId FOR UPDATE")
                .param("namespaceId", request.namespaceId())
                .param("workflowId", request.workflowId())
                .param("requestId", request.requestId())
                .query((rs, rowNum) -> new ExistingRequestId(uuid(rs, "run_id")))
                .optional()
                .orElse(null);
    }

    private void deleteRequestIdRecord(CreateExecutionRequest request, UUID runId) {
        jdbc.sql(
                        "DELETE FROM "
                                + metadataSchema
                                + ".request_id_records WHERE namespace_id = :namespaceId"
                                + " AND workflow_id = :workflowId AND request_id = :requestId"
                                + " AND run_id = :runId")
                .param("namespaceId", request.namespaceId())
                .param("workflowId", request.workflowId())
                .param("requestId", request.requestId())
                .param("runId", runId)
                .update();
    }

    private void terminateCurrentRun(
            CreateExecutionRequest request, ExecutionRecord existing) {
        ExistingRunTermination termination = request.terminateExisting();
        if (termination == null) {
            throw new StoreException.Conflict(
                    "Current run changed; retry start: " + request.workflowId());
        }
        if (!termination.runId().equals(existing.runId())
                || termination.expectedNextEventId() != existing.nextEventId()
                || termination.expectedRecordVersion() != existing.dbRecordVersion()
                || termination.event().eventId() != existing.nextEventId()) {
            throw new StoreException.Conflict(
                    "Current run changed; retry start: " + request.workflowId());
        }
        long newNextEventId =
                validateContiguousEvents(
                        existing.nextEventId(), List.of(termination.event()));
        String sql =
                "UPDATE "
                        + schema
                        + ".executions SET status = 'TERMINATED', close_time = :closeTime,"
                        + " next_event_id = :nextEventId, db_record_version = db_record_version + 1"
                        + " WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                        + " AND workflow_id = :workflowId AND run_id = :runId AND status = 'RUNNING'"
                        + " AND next_event_id = :expectedNextEventId"
                        + " AND db_record_version = :expectedRecordVersion";
        int updated =
                jdbc.sql(sql)
                        .param("closeTime", ts(request.startTime()))
                        .param("nextEventId", newNextEventId)
                        .param("shardId", existing.shardId())
                        .param("namespaceId", existing.namespaceId())
                        .param("workflowId", existing.workflowId())
                        .param("runId", existing.runId())
                        .param("expectedNextEventId", existing.nextEventId())
                        .param("expectedRecordVersion", existing.dbRecordVersion())
                        .update();
        if (updated == 0) {
            throw new StoreException.Conflict(
                    "Current run changed; retry start: " + request.workflowId());
        }
        jdbc.sql(
                        "UPDATE "
                                + schema
                                + ".current_executions SET status = 'TERMINATED',"
                                + " db_record_version = db_record_version + 1, updated_at = now()"
                                + " WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                                + " AND workflow_id = :workflowId AND run_id = :runId")
                .param("shardId", existing.shardId())
                .param("namespaceId", existing.namespaceId())
                .param("workflowId", existing.workflowId())
                .param("runId", existing.runId())
                .update();
        insertEvents(
                request.shardId(),
                request.namespaceId(),
                request.workflowId(),
                existing.runId(),
                List.of(termination.event()));
        if (termination.snapshot() != null) {
            insertSnapshot(
                    request.shardId(),
                    request.namespaceId(),
                    request.workflowId(),
                    existing.runId(),
                    termination.snapshot());
        }
        insertTasks(request.shardId(), termination.tasks());
    }

    private long validateContiguousEvents(long expectedFirstEventId, List<HistoryEvent> events) {
        long expected = expectedFirstEventId;
        for (HistoryEvent event : events) {
            if (event.eventId() != expected) {
                throw new StoreException.InvalidArgument(
                        "History events must be contiguous: expected event id "
                                + expected
                                + " but got "
                                + event.eventId());
            }
            expected++;
        }
        return expected;
    }

    private void insertEvents(
            int shardId, UUID namespaceId, String workflowId, UUID runId, List<HistoryEvent> events) {
        if (events.isEmpty()) {
            return;
        }
        String sql =
                "INSERT INTO "
                        + schema
                        + ".history_events (shard_id, namespace_id, workflow_id, run_id, event_id,"
                        + " event_time, event_type, data)"
                        + " VALUES (:shardId, :namespaceId, :workflowId, :runId, :eventId,"
                        + " :eventTime, :eventType, CAST(:data AS jsonb))";
        JdbcClient.BatchSpec batch = jdbc.sql(sql).batch();
        for (HistoryEvent event : events) {
            batch.entry(
                    entry ->
                            entry
                                    .param("shardId", shardId)
                                    .param("namespaceId", namespaceId)
                                    .param("workflowId", workflowId)
                                    .param("runId", runId)
                                    .param("eventId", event.eventId())
                                    .param("eventTime", ts(event.eventTime()))
                                    .param("eventType", event.eventType())
                                    .param("data", event.dataJson(), Types.VARCHAR));
        }
        batch.update();
    }

    private void insertSnapshot(
            int shardId, UUID namespaceId, String workflowId, UUID runId, ExecutionSnapshot snapshot) {
        String insertSql =
                "INSERT INTO "
                        + schema
                        + ".execution_snapshots (shard_id, namespace_id, workflow_id, run_id,"
                        + " snapshot_event_id, state, created_at)"
                        + " VALUES (:shardId, :namespaceId, :workflowId, :runId, :snapshotEventId,"
                        + " CAST(:state AS jsonb), :createdAt)"
                        + " ON CONFLICT (shard_id, namespace_id, workflow_id, run_id, snapshot_event_id)"
                        + " DO UPDATE SET state = EXCLUDED.state, created_at = EXCLUDED.created_at";
        jdbc.sql(insertSql)
                .param("shardId", shardId)
                .param("namespaceId", namespaceId)
                .param("workflowId", workflowId)
                .param("runId", runId)
                .param("snapshotEventId", snapshot.snapshotEventId())
                .param("state", snapshot.stateJson())
                .param("createdAt", ts(snapshot.createdAt() == null ? Instant.now() : snapshot.createdAt()))
                .update();
        String deleteSql =
                "DELETE FROM "
                        + schema
                        + ".execution_snapshots WHERE shard_id = :shardId"
                        + " AND namespace_id = :namespaceId AND workflow_id = :workflowId"
                        + " AND run_id = :runId AND snapshot_event_id <> :snapshotEventId";
        jdbc.sql(deleteSql)
                .param("shardId", shardId)
                .param("namespaceId", namespaceId)
                .param("workflowId", workflowId)
                .param("runId", runId)
                .param("snapshotEventId", snapshot.snapshotEventId())
                .update();
    }

    private List<ShardTask> insertTasks(int shardId, List<ShardTask> tasks) {
        List<ShardTask> result = new ArrayList<>(tasks.size());
        if (tasks.isEmpty()) {
            return result;
        }
        String insertSql =
                "INSERT INTO "
                        + schema
                        + ".shard_tasks (shard_id, task_kind, task_type, namespace_id, workflow_id, run_id,"
                        + " visibility_time, payload, state, attempt, created_at, dedupe_key)"
                        + " VALUES (:shardId, :taskKind, :taskType, :namespaceId, :workflowId, :runId,"
                        + " :visibilityTime, CAST(:payload AS jsonb), :state, :attempt, :createdAt,"
                        + " :dedupeKey)";
        String plainSql = insertSql + " RETURNING task_id";
        String dedupeSql =
                insertSql
                        + " ON CONFLICT (shard_id, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING"
                        + " RETURNING task_id";
        String findSql =
                "SELECT * FROM "
                        + schema
                        + ".shard_tasks WHERE shard_id = :shardId AND dedupe_key = :dedupeKey";
        for (ShardTask task : tasks) {
            if (task.dedupeKey() == null) {
                Long taskId =
                        bindTask(jdbc.sql(plainSql), shardId, task)
                                .query((rs, rowNum) -> rs.getLong(1))
                                .single();
                result.add(withTaskId(task, taskId));
            } else {
                Long insertedId =
                        bindTask(jdbc.sql(dedupeSql), shardId, task)
                                .query((rs, rowNum) -> rs.getLong(1))
                                .optional()
                                .orElse(null);
                if (insertedId != null) {
                    result.add(withTaskId(task, insertedId));
                } else {
                    ShardTask existing =
                            jdbc.sql(findSql)
                                    .param("shardId", shardId)
                                    .param("dedupeKey", task.dedupeKey())
                                    .query((rs, rowNum) -> mapShardTask(rs))
                                    .optional()
                                    .orElse(null);
                    if (existing != null) {
                        result.add(existing);
                    }
                }
            }
        }
        return result;
    }

    private CurrentExecution findCurrent(
            int shardId, UUID namespaceId, String workflowId, boolean forUpdate) {
        String sql =
                "SELECT * FROM "
                        + schema
                        + ".current_executions WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                        + " AND workflow_id = :workflowId"
                        + (forUpdate ? " FOR UPDATE" : "");
        return jdbc.sql(sql)
                .param("shardId", shardId)
                .param("namespaceId", namespaceId)
                .param("workflowId", workflowId)
                .query(
                        (rs, rowNum) ->
                                new CurrentExecution(
                                        rs.getInt("shard_id"),
                                        uuid(rs, "namespace_id"),
                                        rs.getString("workflow_id"),
                                        uuid(rs, "run_id"),
                                        WorkflowStatus.valueOf(rs.getString("status")),
                                        rs.getLong("db_record_version"),
                                        instant(rs, "updated_at")))
                .optional()
                .orElse(null);
    }

    private record ExistingRequestId(UUID runId) {
    }

    private ExecutionRecord findExecution(
            int shardId, UUID namespaceId, String workflowId, UUID runId, boolean forUpdate) {
        String sql =
                "SELECT * FROM "
                        + schema
                        + ".executions WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                        + " AND workflow_id = :workflowId AND run_id = :runId"
                        + (forUpdate ? " FOR UPDATE" : "");
        return jdbc.sql(sql)
                .param("shardId", shardId)
                .param("namespaceId", namespaceId)
                .param("workflowId", workflowId)
                .param("runId", runId)
                .query((rs, rowNum) -> mapExecution(rs))
                .optional()
                .orElse(null);
    }

    private ExecutionSnapshot findLatestSnapshot(
            int shardId, UUID namespaceId, String workflowId, UUID runId) {
        String sql =
                "SELECT snapshot_event_id, state, created_at FROM "
                        + schema
                        + ".execution_snapshots WHERE shard_id = :shardId"
                        + " AND namespace_id = :namespaceId AND workflow_id = :workflowId"
                        + " AND run_id = :runId ORDER BY snapshot_event_id DESC LIMIT 1";
        return jdbc.sql(sql)
                .param("shardId", shardId)
                .param("namespaceId", namespaceId)
                .param("workflowId", workflowId)
                .param("runId", runId)
                .query(
                        (rs, rowNum) ->
                                new ExecutionSnapshot(
                                        rs.getLong("snapshot_event_id"),
                                        rs.getString("state"),
                                        instant(rs, "created_at")))
                .optional()
                .orElse(null);
    }

    private List<HistoryEvent> readEvents(
            int shardId,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            long toEventId,
            int maxBytes) {
        String sql =
                "SELECT event_id, event_time, event_type, data FROM "
                        + schema
                        + ".history_events WHERE shard_id = :shardId AND namespace_id = :namespaceId"
                        + " AND workflow_id = :workflowId AND run_id = :runId"
                        + " AND event_id >= :fromEventId AND event_id <= :toEventId ORDER BY event_id";
        return jdbc.sql(sql)
                .param("shardId", shardId)
                .param("namespaceId", namespaceId)
                .param("workflowId", workflowId)
                .param("runId", runId)
                .param("fromEventId", fromEventId)
                .param("toEventId", toEventId)
                .query(
                        rs -> {
                            List<HistoryEvent> events = new ArrayList<>();
                            int bytes = 0;
                            while (rs.next()) {
                                HistoryEvent event =
                                        new HistoryEvent(
                                                rs.getLong("event_id"),
                                                instant(rs, "event_time"),
                                                rs.getString("event_type"),
                                                rs.getString("data"));
                                int eventBytes = eventBytes(event);
                                if (!events.isEmpty() && bytes + eventBytes > maxBytes) {
                                    break;
                                }
                                events.add(event);
                                bytes += eventBytes;
                            }
                            return events;
                        });
    }

    private record RowState(
            long nextEventId, long recordVersion, WorkflowStatus status, Instant closeTime) {
    }
}
