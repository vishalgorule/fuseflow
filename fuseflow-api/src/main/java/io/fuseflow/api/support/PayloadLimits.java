package io.fuseflow.api.support;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;

import java.nio.charset.StandardCharsets;

/**
 * Enforces the 2 MB payload limit for workflow and activity data fields.
 */
public final class PayloadLimits {

    public static final int MAX_PAYLOAD_BYTES = 2 * 1024 * 1024;

    private PayloadLimits() {
    }

    public static void check(Object payload, String field) {
        if (payload == null) {
            return;
        }
        int size = Json.write(payload).getBytes(StandardCharsets.UTF_8).length;
        if (size > MAX_PAYLOAD_BYTES) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, field + " exceeds the 2 MB payload limit");
        }
    }
}
