package io.fuseflow.persistence.postgres;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.core.simple.JdbcClient.StatementSpec;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

/**
 * Shared Spring JDBC helpers for the Postgres adapters.
 */
final class PostgresSupport {

    private PostgresSupport() {
    }

    static String schema(String schema) {
        if (schema == null || !schema.matches("[a-z_][a-z0-9_]*")) {
            throw new IllegalArgumentException("Invalid schema name: " + schema);
        }
        return schema;
    }

    static JdbcClient jdbcClient(DataSource dataSource) {
        return JdbcClient.create(dataSource);
    }

    static TransactionTemplate transactionTemplate(DataSource dataSource) {
        return new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    static OffsetDateTime ts(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    static UUID uuid(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, UUID.class);
    }

    static boolean isUniqueViolation(DataAccessException e) {
        Throwable cause = e.getMostSpecificCause();
        return cause instanceof SQLException sql && "23505".equals(sql.getSQLState());
    }

    /**
     * Binds positional {@code ?} parameters with explicit JDBC types.
     */
    static StatementSpec bindPositional(StatementSpec spec, List<Object> params) {
        for (int i = 0; i < params.size(); i++) {
            int index = i + 1;
            Object value = params.get(i);
            if (value == null) {
                spec = spec.param(index, null, Types.OTHER);
            } else if (value instanceof UUID uuidValue) {
                spec = spec.param(index, uuidValue, Types.OTHER);
            } else if (value instanceof Instant instantValue) {
                spec = spec.param(index, ts(instantValue), Types.TIMESTAMP_WITH_TIMEZONE);
            } else if (value instanceof Integer intValue) {
                spec = spec.param(index, intValue, Types.INTEGER);
            } else if (value instanceof Long longValue) {
                spec = spec.param(index, longValue, Types.BIGINT);
            } else if (value instanceof Double doubleValue) {
                spec = spec.param(index, doubleValue, Types.DOUBLE);
            } else if (value instanceof Boolean booleanValue) {
                spec = spec.param(index, booleanValue, Types.BOOLEAN);
            } else {
                spec = spec.param(index, value.toString(), Types.VARCHAR);
            }
        }
        return spec;
    }
}
