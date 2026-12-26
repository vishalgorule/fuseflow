package io.fuseflow.api.grpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.persistence.spi.model.HistoryEvent;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Parsing and conversion helpers shared by the gRPC services.
 */
final class GrpcSupport {

    private GrpcSupport() {
    }

    static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }

    static UUID uuidOrNull(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid runId: " + value);
        }
    }

    static long parsePageToken(String token) {
        if (token == null || token.isBlank()) {
            return 0;
        }
        try {
            return Long.parseLong(token);
        } catch (NumberFormatException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid next_page_token");
        }
    }

    static Object parseJsonBytes(ByteString bytes) {
        if (bytes == null || bytes.isEmpty()) {
            return null;
        }
        String json = bytes.toStringUtf8();
        if (json.isBlank()) {
            return null;
        }
        try {
            return Json.readValue(json);
        } catch (RuntimeException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid JSON payload");
        }
    }

    static Map<String, Object> parseJsonMap(ByteString bytes) {
        Object value = parseJsonBytes(bytes);
        if (value == null) {
            return Map.of();
        }
        if (!(value instanceof Map<?, ?> map)) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Expected a JSON object");
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            result.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        return result;
    }

    static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    static ByteString jsonBytes(Object value) {
        return value == null ? ByteString.EMPTY : ByteString.copyFromUtf8(Json.write(value));
    }

    static io.fuseflow.api.v1.HistoryEvent event(HistoryEvent event) {
        return io.fuseflow.api.v1.HistoryEvent.newBuilder()
                .setEventId(event.eventId())
                .setEventTime(timestamp(event.eventTime()))
                .setEventType(event.eventType())
                .setData(
                        ByteString.copyFromUtf8(
                                event.dataJson() == null ? "{}" : event.dataJson()))
                .build();
    }
}
