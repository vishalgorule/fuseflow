package io.fuseflow.persistence.postgres;

import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.VisibilityPage;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityQuery.AttributeOp;
import io.fuseflow.persistence.spi.model.VisibilityQuery.AttributePredicate;
import io.fuseflow.persistence.spi.model.VisibilityQuery.Expr;
import io.fuseflow.persistence.spi.model.VisibilityRecord;
import io.fuseflow.persistence.spi.model.WorkflowStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.fuseflow.persistence.postgres.PostgresSupport.instant;
import static io.fuseflow.persistence.postgres.PostgresSupport.ts;
import static io.fuseflow.persistence.postgres.PostgresSupport.uuid;

/**
 * Postgres implementation of {@link VisibilityStore}.
 */
public final class PostgresVisibilityStore implements VisibilityStore {

    public static final String DEFAULT_SCHEMA = "visibility";

    private static final Base64.Encoder B64 = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DECODER = Base64.getUrlDecoder();

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final String schema;

    public PostgresVisibilityStore(DataSource dataSource) {
        this(dataSource, DEFAULT_SCHEMA);
    }

    public PostgresVisibilityStore(DataSource dataSource, String schema) {
        this.schema = PostgresSupport.schema(schema);
        this.jdbc = PostgresSupport.jdbcClient(dataSource);
        this.tx = PostgresSupport.transactionTemplate(dataSource);
    }

    private static void requireEquality(AttributePredicate predicate) {
        if (predicate.op() != AttributeOp.EQ) {
            throw new StoreException.InvalidArgument(
                    "Operator " + predicate.op() + " is not supported for " + predicate.value().type());
        }
    }

    private static String sqlOperator(AttributeOp op) {
        return switch (op) {
            case EQ -> "=";
            case NE -> "<>";
            case GT -> ">";
            case GTE -> ">=";
            case LT -> "<";
            case LTE -> "<=";
        };
    }

    private static VisibilityRecord mapVisibility(ResultSet rs) throws SQLException {
        return new VisibilityRecord(
                uuid(rs, "namespace_id"),
                rs.getString("workflow_id"),
                uuid(rs, "run_id"),
                rs.getString("workflow_type"),
                rs.getString("task_queue"),
                WorkflowStatus.valueOf(rs.getString("status")),
                instant(rs, "start_time"),
                instant(rs, "close_time"),
                instant(rs, "execution_time"),
                rs.getLong("history_length"),
                rs.getString("memo"),
                rs.getString("parent_workflow_id"),
                rs.getString("root_workflow_id"),
                instant(rs, "update_time"));
    }

    @Override
    public void recordStarted(VisibilityRecord record) {
        tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".visibility AS v (namespace_id, workflow_id, run_id, workflow_type,"
                                    + " task_queue, status, start_time, close_time, execution_time, history_length,"
                                    + " memo, parent_workflow_id, root_workflow_id, update_time) VALUES"
                                    + " (:namespaceId, :workflowId, :runId, :workflowType, :taskQueue, :status,"
                                    + " :startTime, :closeTime, :executionTime, :historyLength, CAST(:memo AS jsonb),"
                                    + " :parentWorkflowId, :rootWorkflowId, :updateTime) ON CONFLICT (namespace_id,"
                                    + " workflow_id, run_id) DO UPDATE SET workflow_type = EXCLUDED.workflow_type,"
                                    + " task_queue = EXCLUDED.task_queue, status = CASE WHEN v.status = 'RUNNING'"
                                    + " THEN EXCLUDED.status ELSE v.status END, start_time = EXCLUDED.start_time,"
                                    + " execution_time = COALESCE(EXCLUDED.execution_time, v.execution_time), memo ="
                                    + " EXCLUDED.memo, parent_workflow_id = EXCLUDED.parent_workflow_id,"
                                    + " root_workflow_id = EXCLUDED.root_workflow_id, update_time ="
                                    + " EXCLUDED.update_time";
                    bindVisibilityRecord(jdbc.sql(sql), record).update();
                    return null;
                });
    }

    @Override
    public void recordClosed(VisibilityRecord record) {
        tx.execute(
                status -> {
                    String sql =
                            "INSERT INTO "
                                    + schema
                                    + ".visibility AS v (namespace_id, workflow_id, run_id, workflow_type,"
                                    + " task_queue, status, start_time, close_time, execution_time,"
                                    + " history_length, memo, parent_workflow_id, root_workflow_id, update_time)"
                                    + " VALUES (:namespaceId, :workflowId, :runId, :workflowType, :taskQueue,"
                                    + " :status, :startTime, :closeTime, :executionTime, :historyLength,"
                                    + " CAST(:memo AS jsonb), :parentWorkflowId, :rootWorkflowId, :updateTime)"
                                    + " ON CONFLICT (namespace_id, workflow_id, run_id) DO UPDATE SET"
                                    + " workflow_type = EXCLUDED.workflow_type, task_queue = EXCLUDED.task_queue,"
                                    + " status = EXCLUDED.status, close_time = EXCLUDED.close_time,"
                                    + " execution_time = EXCLUDED.execution_time,"
                                    + " history_length = EXCLUDED.history_length, memo = EXCLUDED.memo,"
                                    + " update_time = EXCLUDED.update_time";
                    bindVisibilityRecord(jdbc.sql(sql), record).update();
                    return null;
                });
    }

    @Override
    public void upsertSearchAttributes(
            UUID namespaceId, String workflowId, UUID runId, Map<String, AttributeValue> attributes) {
        tx.execute(
                status -> {
                    String deleteSql =
                            "DELETE FROM "
                                    + schema
                                    + ".visibility_attributes WHERE namespace_id = :namespaceId"
                                    + " AND workflow_id = :workflowId AND run_id = :runId";
                    jdbc.sql(deleteSql)
                            .param("namespaceId", namespaceId)
                            .param("workflowId", workflowId)
                            .param("runId", runId)
                            .update();
                    if (attributes == null || attributes.isEmpty()) {
                        return null;
                    }
                    String insertSql =
                            "INSERT INTO "
                                    + schema
                                    + ".visibility_attributes (namespace_id, workflow_id, run_id, attr_name,"
                                    + " attr_index, value_text, value_num, value_bool, value_time)"
                                    + " VALUES (:namespaceId, :workflowId, :runId, :attrName, :attrIndex,"
                                    + " :valueText, :valueNum, :valueBool, :valueTime)";
                    JdbcClient.BatchSpec batch = jdbc.sql(insertSql).batch();
                    int entries = 0;
                    for (Map.Entry<String, AttributeValue> entry : attributes.entrySet()) {
                        entries +=
                                addAttributeEntries(
                                        batch, namespaceId, workflowId, runId, entry.getKey(), entry.getValue());
                    }
                    if (entries > 0) {
                        batch.update();
                    }
                    return null;
                });
    }

    @Override
    public VisibilityPage list(
            UUID namespaceId, VisibilityQuery query, OrderBy orderBy, String pageToken, int pageSize) {
        if (pageSize < 1) {
            throw new StoreException.InvalidArgument("pageSize must be at least 1");
        }
        OrderBy effectiveOrder = orderBy == null ? OrderBy.START_TIME_DESC : orderBy;
        VisibilityQuery effectiveQuery = query == null ? VisibilityQuery.all() : query;
        String queryHash = queryHash(namespaceId, effectiveQuery, effectiveOrder);
        PageKey key = pageToken == null ? null : decodeToken(pageToken, queryHash);

        int fetchSize = pageSize + 1;
        return tx.execute(
                status -> {
                    List<Object> params = new ArrayList<>();
                    StringBuilder sql =
                            new StringBuilder("SELECT v.* FROM ").append(schema).append(".visibility v WHERE ");
                    appendFilters(sql, params, namespaceId, effectiveQuery);
                    appendKeyset(sql, params, effectiveOrder, key);
                    appendOrderBy(sql, effectiveOrder);
                    sql.append(" LIMIT ?");
                    params.add(fetchSize);

                    List<VisibilityRecord> rows =
                            PostgresSupport.bindPositional(jdbc.sql(sql.toString()), params)
                                    .query((rs, rowNum) -> mapVisibility(rs))
                                    .list();
                    String nextToken = null;
                    if (rows.size() > pageSize) {
                        rows = new ArrayList<>(rows.subList(0, pageSize));
                        VisibilityRecord last = rows.get(rows.size() - 1);
                        nextToken = encodeToken(effectiveOrder, last, queryHash);
                    }
                    return new VisibilityPage(List.copyOf(rows), nextToken);
                });
    }

    @Override
    public long count(UUID namespaceId, VisibilityQuery query) {
        VisibilityQuery effectiveQuery = query == null ? VisibilityQuery.all() : query;
        return tx.execute(
                status -> {
                    List<Object> params = new ArrayList<>();
                    StringBuilder sql =
                            new StringBuilder("SELECT count(*) FROM ")
                                    .append(schema)
                                    .append(".visibility v WHERE ");
                    appendFilters(sql, params, namespaceId, effectiveQuery);
                    return PostgresSupport.bindPositional(jdbc.sql(sql.toString()), params)
                            .query((rs, rowNum) -> rs.getLong(1))
                            .single();
                });
    }

    @Override
    public boolean isSearchAttributeInUse(String name) {
        return tx.execute(
                status ->
                        jdbc.sql(
                                        "SELECT EXISTS (SELECT 1 FROM "
                                                + schema
                                                + ".visibility_attributes WHERE attr_name = :name)")
                                .param("name", name)
                                .query((rs, rowNum) -> rs.getBoolean(1))
                                .single());
    }

    @Override
    public void delete(UUID namespaceId, String workflowId, UUID runId) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "DELETE FROM "
                                            + schema
                                            + ".visibility_attributes WHERE namespace_id = :namespaceId"
                                            + " AND workflow_id = :workflowId AND run_id = :runId")
                            .param("namespaceId", namespaceId)
                            .param("workflowId", workflowId)
                            .param("runId", runId)
                            .update();
                    jdbc.sql(
                                    "DELETE FROM "
                                            + schema
                                            + ".visibility WHERE namespace_id = :namespaceId"
                                            + " AND workflow_id = :workflowId AND run_id = :runId")
                            .param("namespaceId", namespaceId)
                            .param("workflowId", workflowId)
                            .param("runId", runId)
                            .update();
                    return null;
                });
    }

    @Override
    public void deleteNamespace(UUID namespaceId) {
        tx.execute(
                status -> {
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".visibility_attributes WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    jdbc.sql(
                                    "DELETE FROM " + schema
                                            + ".visibility WHERE namespace_id = :namespaceId")
                            .param("namespaceId", namespaceId)
                            .update();
                    return null;
                });
    }

    private JdbcClient.StatementSpec bindVisibilityRecord(
            JdbcClient.StatementSpec spec, VisibilityRecord record) {
        return spec.param("namespaceId", record.namespaceId())
                .param("workflowId", record.workflowId())
                .param("runId", record.runId())
                .param("workflowType", record.workflowType())
                .param("taskQueue", record.taskQueue())
                .param("status", record.status().name())
                .param("startTime", ts(record.startTime()))
                .param("closeTime", ts(record.closeTime()))
                .param("executionTime", ts(record.executionTime()))
                .param("historyLength", record.historyLength())
                .param("memo", record.memoJson())
                .param("parentWorkflowId", record.parentWorkflowId())
                .param("rootWorkflowId", record.rootWorkflowId())
                .param("updateTime", ts(record.updateTime() == null ? Instant.now() : record.updateTime()));
    }

    private int addAttributeEntries(
            JdbcClient.BatchSpec batch,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String name,
            AttributeValue value) {
        if (value.type()
                == io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType.KEYWORD_LIST) {
            List<String> values = value.listValues();
            for (int index = 0; index < values.size(); index++) {
                addAttributeRow(
                        batch,
                        namespaceId,
                        workflowId,
                        runId,
                        name,
                        index,
                        values.get(index),
                        null,
                        null,
                        null);
            }
            return values.size();
        }
        switch (value.type()) {
            case KEYWORD, TEXT -> {
                addAttributeRow(
                        batch, namespaceId, workflowId, runId, name, 0, value.textValue(), null, null, null);
                return 1;
            }
            case INT, DOUBLE -> {
                addAttributeRow(
                        batch, namespaceId, workflowId, runId, name, 0, null, value.numberValue(), null, null);
                return 1;
            }
            case BOOL -> {
                addAttributeRow(
                        batch, namespaceId, workflowId, runId, name, 0, null, null, value.boolValue(), null);
                return 1;
            }
            case DATETIME -> {
                addAttributeRow(
                        batch, namespaceId, workflowId, runId, name, 0, null, null, null, value.timeValue());
                return 1;
            }
            default -> throw new StoreException.InvalidArgument("Unsupported search attribute type");
        }
    }

    private void addAttributeRow(
            JdbcClient.BatchSpec batch,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String name,
            int index,
            String text,
            Double num,
            Boolean bool,
            Instant time) {
        batch.entry(
                entry ->
                        entry
                                .param("namespaceId", namespaceId)
                                .param("workflowId", workflowId)
                                .param("runId", runId)
                                .param("attrName", name)
                                .param("attrIndex", index)
                                .param("valueText", text, Types.VARCHAR)
                                .param("valueNum", num, Types.DOUBLE)
                                .param("valueBool", bool, Types.BOOLEAN)
                                .param("valueTime", ts(time), Types.TIMESTAMP_WITH_TIMEZONE));
    }

    private void appendFilters(
            StringBuilder sql, List<Object> params, UUID namespaceId, VisibilityQuery query) {
        sql.append("v.namespace_id = ?");
        params.add(namespaceId);
        if (query.expression() != null) {
            sql.append(" AND (");
            compileExpression(sql, params, query.expression());
            sql.append(")");
            return;
        }
        if (query.workflowId() != null) {
            sql.append(" AND v.workflow_id = ?");
            params.add(query.workflowId());
        }
        if (query.workflowType() != null) {
            sql.append(" AND v.workflow_type = ?");
            params.add(query.workflowType());
        }
        if (query.taskQueue() != null) {
            sql.append(" AND v.task_queue = ?");
            params.add(query.taskQueue());
        }
        if (!query.statuses().isEmpty()) {
            String placeholders =
                    String.join(", ", java.util.Collections.nCopies(query.statuses().size(), "?"));
            sql.append(" AND v.status IN (").append(placeholders).append(")");
            for (WorkflowStatus status : query.statuses()) {
                params.add(status.name());
            }
        }
        if (query.startTimeFrom() != null) {
            sql.append(" AND v.start_time >= ?");
            params.add(query.startTimeFrom());
        }
        if (query.startTimeTo() != null) {
            sql.append(" AND v.start_time <= ?");
            params.add(query.startTimeTo());
        }
        for (AttributePredicate predicate : query.attributes()) {
            sql.append(" AND EXISTS (SELECT 1 FROM ")
                    .append(schema)
                    .append(".visibility_attributes a WHERE a.namespace_id = v.namespace_id")
                    .append(" AND a.workflow_id = v.workflow_id AND a.run_id = v.run_id")
                    .append(" AND a.attr_name = ? AND ");
            params.add(predicate.name());
            AttributeValue value = predicate.value();
            if (value == null) {
                throw new StoreException.InvalidArgument("Attribute predicate value is required");
            }
            String column;
            Object param;
            switch (value.type()) {
                case KEYWORD, KEYWORD_LIST, TEXT -> {
                    requireEquality(predicate);
                    column = "a.value_text";
                    param = value.textValue();
                }
                case INT, DOUBLE -> {
                    column = "a.value_num";
                    param = value.numberValue();
                }
                case BOOL -> {
                    requireEquality(predicate);
                    column = "a.value_bool";
                    param = value.boolValue();
                }
                case DATETIME -> {
                    column = "a.value_time";
                    param = value.timeValue();
                }
                default -> throw new StoreException.InvalidArgument("Unsupported attribute type");
            }
            sql.append(column).append(' ').append(sqlOperator(predicate.op())).append(" ?)");
            params.add(param);
        }
    }


    private void compileExpression(StringBuilder sql, List<Object> params, Expr expression) {
        if (expression instanceof VisibilityQuery.And and) {
            sql.append("(");
            compileExpression(sql, params, and.left());
            sql.append(" AND ");
            compileExpression(sql, params, and.right());
            sql.append(")");
        } else if (expression instanceof VisibilityQuery.Or or) {
            sql.append("(");
            compileExpression(sql, params, or.left());
            sql.append(" OR ");
            compileExpression(sql, params, or.right());
            sql.append(")");
        } else if (expression instanceof VisibilityQuery.Not not) {
            sql.append("NOT (");
            compileExpression(sql, params, not.operand());
            sql.append(")");
        } else if (expression instanceof VisibilityQuery.Comparison comparison) {
            compileComparison(sql, params, comparison);
        } else if (expression instanceof VisibilityQuery.In in) {
            compileIn(sql, params, in);
        } else {
            throw new StoreException.InvalidArgument("Unsupported visibility expression");
        }
    }

    private void compileComparison(
            StringBuilder sql, List<Object> params, VisibilityQuery.Comparison comparison) {
        String field = comparison.field();
        String column = builtInColumn(field);
        AttributeValue value = comparison.value();
        if (value == null) {
            throw new StoreException.InvalidArgument("Predicate value is required");
        }
        if (column != null) {
            sql.append(column).append(' ').append(sqlOperator(comparison.op())).append(' ');
            if (field.equals("RunId")) {
                sql.append("CAST(? AS uuid)");
                params.add(value.textValue());
            } else if (field.equals("HistoryLength")) {
                sql.append("?");
                params.add(value.numberValue().longValue());
            } else {
                sql.append("?");
                params.add(builtInParam(field, value));
            }
            return;
        }
        sql.append("EXISTS (SELECT 1 FROM ").append(schema)
                .append(".visibility_attributes a WHERE a.namespace_id = v.namespace_id")
                .append(" AND a.workflow_id = v.workflow_id AND a.run_id = v.run_id")
                .append(" AND a.attr_name = ? AND ");
        params.add(field);
        appendAttributeComparison(sql, params, comparison.op(), value);
        sql.append(')');
    }

    private void compileIn(StringBuilder sql, List<Object> params, VisibilityQuery.In in) {
        String field = in.field();
        String column = builtInColumn(field);
        if (in.values().isEmpty()) {
            throw new StoreException.InvalidArgument("IN list must not be empty");
        }
        if (column != null) {
            sql.append(column).append(" IN (");
            for (int i = 0; i < in.values().size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                AttributeValue value = in.values().get(i);
                if (field.equals("RunId")) {
                    sql.append("CAST(? AS uuid)");
                    params.add(value.textValue());
                } else if (field.equals("HistoryLength")) {
                    sql.append("?");
                    params.add(value.numberValue().longValue());
                } else {
                    sql.append("?");
                    params.add(builtInParam(field, value));
                }
            }
            sql.append(")");
            return;
        }
        sql.append("EXISTS (SELECT 1 FROM ").append(schema)
                .append(".visibility_attributes a WHERE a.namespace_id = v.namespace_id")
                .append(" AND a.workflow_id = v.workflow_id AND a.run_id = v.run_id")
                .append(" AND a.attr_name = ? AND ");
        params.add(field);
        AttributeValue first = in.values().get(0);
        String valueColumn = attributeColumn(first.type());
        sql.append(valueColumn).append(" IN (");
        for (int i = 0; i < in.values().size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append('?');
            params.add(attributeParam(in.values().get(i)));
        }
        sql.append("))");
    }

    private void appendAttributeComparison(
            StringBuilder sql, List<Object> params, AttributeOp op, AttributeValue value) {
        String column = attributeColumn(value.type());
        if (value.type() == io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType.TEXT
                && op != AttributeOp.EQ
                && op != AttributeOp.NE) {
            throw new StoreException.InvalidArgument("Only = and != are supported for Text attributes");
        }
        if (value.type() == io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType.BOOL
                && op != AttributeOp.EQ
                && op != AttributeOp.NE) {
            throw new StoreException.InvalidArgument("Only = and != are supported for Bool attributes");
        }
        sql.append(column).append(' ').append(sqlOperator(op)).append(" ?");
        params.add(attributeParam(value));
    }

    private static String builtInColumn(String field) {
        return switch (field) {
            case "WorkflowId" -> "v.workflow_id";
            case "RunId" -> "v.run_id";
            case "WorkflowType" -> "v.workflow_type";
            case "TaskQueue" -> "v.task_queue";
            case "ExecutionStatus", "WorkflowStatus" -> "v.status";
            case "StartTime" -> "v.start_time";
            case "CloseTime" -> "v.close_time";
            case "ExecutionTime" -> "v.execution_time";
            case "HistoryLength" -> "v.history_length";
            default -> null;
        };
    }

    private static Object builtInParam(String field, AttributeValue value) {
        return switch (field) {
            case "WorkflowId", "WorkflowType", "TaskQueue" -> value.textValue();
            case "ExecutionStatus", "WorkflowStatus" -> value.textValue();
            case "StartTime", "CloseTime", "ExecutionTime" -> value.timeValue();
            default -> value.numberValue();
        };
    }

    private static String attributeColumn(
            io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType type) {
        return switch (type) {
            case KEYWORD, KEYWORD_LIST, TEXT -> "a.value_text";
            case INT, DOUBLE -> "a.value_num";
            case BOOL -> "a.value_bool";
            case DATETIME -> "a.value_time";
        };
    }

    private static Object attributeParam(AttributeValue value) {
        return switch (value.type()) {
            case KEYWORD, KEYWORD_LIST, TEXT -> value.textValue();
            case INT, DOUBLE -> value.numberValue();
            case BOOL -> value.boolValue();
            case DATETIME -> value.timeValue();
        };
    }

    private void appendKeyset(StringBuilder sql, List<Object> params, OrderBy orderBy, PageKey key) {
        if (key == null) {
            return;
        }
        switch (orderBy) {
            case START_TIME_DESC -> {
                sql.append(" AND (v.start_time, v.workflow_id, v.run_id) < (?, ?, ?)");
                params.add(Instant.ofEpochMilli(Long.parseLong(key.orderValue())));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case START_TIME_ASC -> {
                sql.append(" AND (v.start_time, v.workflow_id, v.run_id) > (?, ?, ?)");
                params.add(Instant.ofEpochMilli(Long.parseLong(key.orderValue())));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case CLOSE_TIME_DESC -> {
                sql.append(
                        " AND (COALESCE(v.close_time, 'infinity'::timestamptz), v.workflow_id, v.run_id)"
                                + " < (CAST(? AS timestamptz), ?, ?)");
                params.add(
                        "INF".equals(key.orderValue())
                                ? null
                                : Instant.ofEpochMilli(Long.parseLong(key.orderValue())));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case CLOSE_TIME_ASC -> {
                sql.append(
                        " AND (COALESCE(v.close_time, 'infinity'::timestamptz), v.workflow_id, v.run_id)"
                                + " > (CAST(? AS timestamptz), ?, ?)");
                params.add(
                        "INF".equals(key.orderValue())
                                ? null
                                : Instant.ofEpochMilli(Long.parseLong(key.orderValue())));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case WORKFLOW_ID_ASC -> {
                sql.append(" AND (v.workflow_id, v.run_id) > (?, ?)");
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case WORKFLOW_ID_DESC -> {
                sql.append(" AND (v.workflow_id, v.run_id) < (?, ?)");
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case EXECUTION_TIME_DESC -> {
                sql.append(
                        " AND (COALESCE(v.execution_time, v.start_time), v.workflow_id, v.run_id)"
                                + " < (CAST(? AS timestamptz), ?, ?)");
                params.add(Instant.ofEpochMilli(Long.parseLong(key.orderValue())));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case EXECUTION_TIME_ASC -> {
                sql.append(
                        " AND (COALESCE(v.execution_time, v.start_time), v.workflow_id, v.run_id)"
                                + " > (CAST(? AS timestamptz), ?, ?)");
                params.add(Instant.ofEpochMilli(Long.parseLong(key.orderValue())));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case HISTORY_LENGTH_DESC -> {
                sql.append(" AND (v.history_length, v.workflow_id, v.run_id) < (?, ?, ?)");
                params.add(Long.parseLong(key.orderValue()));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            case HISTORY_LENGTH_ASC -> {
                sql.append(" AND (v.history_length, v.workflow_id, v.run_id) > (?, ?, ?)");
                params.add(Long.parseLong(key.orderValue()));
                params.add(key.workflowId());
                params.add(key.runId());
            }
            default -> throw new StoreException.InvalidArgument("Unsupported order: " + orderBy);
        }
    }

    private void appendOrderBy(StringBuilder sql, OrderBy orderBy) {
        switch (orderBy) {
            case START_TIME_DESC -> sql.append(" ORDER BY v.start_time DESC, v.workflow_id DESC, v.run_id DESC");
            case START_TIME_ASC -> sql.append(" ORDER BY v.start_time ASC, v.workflow_id ASC, v.run_id ASC");
            case CLOSE_TIME_DESC -> sql.append(
                    " ORDER BY COALESCE(v.close_time, 'infinity'::timestamptz) DESC,"
                            + " v.workflow_id DESC, v.run_id DESC");
            case CLOSE_TIME_ASC -> sql.append(
                    " ORDER BY COALESCE(v.close_time, 'infinity'::timestamptz) ASC,"
                            + " v.workflow_id ASC, v.run_id ASC");
            case WORKFLOW_ID_ASC -> sql.append(" ORDER BY v.workflow_id ASC, v.run_id ASC");
            case WORKFLOW_ID_DESC -> sql.append(" ORDER BY v.workflow_id DESC, v.run_id DESC");
            case EXECUTION_TIME_DESC -> sql.append(
                    " ORDER BY COALESCE(v.execution_time, v.start_time) DESC,"
                            + " v.workflow_id DESC, v.run_id DESC");
            case EXECUTION_TIME_ASC -> sql.append(
                    " ORDER BY COALESCE(v.execution_time, v.start_time) ASC,"
                            + " v.workflow_id ASC, v.run_id ASC");
            case HISTORY_LENGTH_DESC -> sql.append(
                    " ORDER BY v.history_length DESC, v.workflow_id DESC, v.run_id DESC");
            case HISTORY_LENGTH_ASC -> sql.append(
                    " ORDER BY v.history_length ASC, v.workflow_id ASC, v.run_id ASC");
            default -> throw new StoreException.InvalidArgument("Unsupported order: " + orderBy);
        }
    }

    private String queryHash(UUID namespaceId, VisibilityQuery query, OrderBy orderBy) {
        String canonical = namespaceId + "|" + orderBy + "|" + query;
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (int i = 0; i < 8; i++) {
                hex.append(String.format("%02x", digest[i]));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private String encodeToken(OrderBy orderBy, VisibilityRecord last, String queryHash) {
        String orderValue;
        switch (orderBy) {
            case START_TIME_DESC, START_TIME_ASC -> orderValue = Long.toString(last.startTime().toEpochMilli());
            case CLOSE_TIME_DESC, CLOSE_TIME_ASC -> orderValue =
                    last.closeTime() == null ? "INF" : Long.toString(last.closeTime().toEpochMilli());
            case EXECUTION_TIME_DESC, EXECUTION_TIME_ASC -> orderValue =
                    Long.toString(
                            (last.executionTime() == null ? last.startTime() : last.executionTime())
                                    .toEpochMilli());
            case HISTORY_LENGTH_DESC, HISTORY_LENGTH_ASC -> orderValue =
                    Long.toString(last.historyLength());
            case WORKFLOW_ID_ASC, WORKFLOW_ID_DESC -> orderValue = "";
            default -> orderValue = "";
        }
        return B64.encodeToString(orderBy.name().getBytes(StandardCharsets.UTF_8))
                + "."
                + B64.encodeToString(orderValue.getBytes(StandardCharsets.UTF_8))
                + "."
                + B64.encodeToString(last.workflowId().getBytes(StandardCharsets.UTF_8))
                + "."
                + B64.encodeToString(last.runId().toString().getBytes(StandardCharsets.UTF_8))
                + "."
                + B64.encodeToString(queryHash.getBytes(StandardCharsets.UTF_8));
    }

    private PageKey decodeToken(String token, String expectedHash) {
        try {
            String[] parts = token.split("\\.");
            if (parts.length != 5) {
                throw new StoreException.InvalidArgument("Invalid page token");
            }
            String orderBy = new String(B64_DECODER.decode(parts[0]), StandardCharsets.UTF_8);
            String orderValue = new String(B64_DECODER.decode(parts[1]), StandardCharsets.UTF_8);
            String workflowId = new String(B64_DECODER.decode(parts[2]), StandardCharsets.UTF_8);
            UUID runId =
                    UUID.fromString(new String(B64_DECODER.decode(parts[3]), StandardCharsets.UTF_8));
            String hash = new String(B64_DECODER.decode(parts[4]), StandardCharsets.UTF_8);
            if (!hash.equals(expectedHash)) {
                throw new StoreException.InvalidArgument("Page token does not match the query");
            }
            OrderBy currentOrder = OrderBy.valueOf(orderBy);
            return new PageKey(currentOrder, orderValue, workflowId, runId);
        } catch (StoreException.InvalidArgument e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StoreException.InvalidArgument("Invalid page token");
        }
    }

    private record PageKey(OrderBy orderBy, String orderValue, String workflowId, UUID runId) {
    }
}
