package io.fuseflow.api.support;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest.ConflictPolicy;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest.ReusePolicy;
import io.fuseflow.persistence.spi.model.OrderBy;

import java.util.UUID;

/**
 * Parses and validates common REST request fields.
 */
public final class RequestParsing {

    private RequestParsing() {
    }

    public static ReusePolicy parseReusePolicy(String value) {
        if (value == null || value.isBlank()) {
            return ReusePolicy.ALLOW_DUPLICATE;
        }
        try {
            return ReusePolicy.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unknown workflowIdReusePolicy: " + value);
        }
    }

    public static ConflictPolicy parseConflictPolicy(String value) {
        if (value == null || value.isBlank()) {
            return ConflictPolicy.FAIL;
        }
        try {
            return ConflictPolicy.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unknown workflowIdConflictPolicy: " + value);
        }
    }

    public static OrderBy parseOrderBy(String value) {
        if (value == null || value.isBlank()) {
            return OrderBy.START_TIME_DESC;
        }
        try {
            return OrderBy.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Unknown orderBy: " + value);
        }
    }

    public static UUID parseUuidOrNull(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid runId: " + value);
        }
    }
}
