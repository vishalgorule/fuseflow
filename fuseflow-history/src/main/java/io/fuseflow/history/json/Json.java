package io.fuseflow.history.json;

import io.fuseflow.history.error.HistoryException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Small JSON helper around Jackson 3. Payloads are stored as JSON in history events and task rows.
 */
public final class Json {

    private static final ObjectMapper MAPPER = JsonMapper.shared();

    private Json() {
    }

    public static String write(Object value) {
        return MAPPER.writeValueAsString(value);
    }

    public static Object readValue(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        return MAPPER.readValue(json, Object.class);
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> readMap(String json) {
        if (json == null || json.isBlank()) {
            return new LinkedHashMap<>();
        }
        Object value = MAPPER.readValue(json, Object.class);
        if (value instanceof Map<?, ?> map) {
            return (Map<String, Object>) map;
        }
        throw new IllegalArgumentException("Expected a JSON object");
    }

    public static String string(Map<String, Object> map, String key) {
        Object value = map.get(key);
        return value == null ? null : String.valueOf(value);
    }

    public static String requiredString(Map<String, Object> map, String key) {
        String value = string(map, key);
        if (value == null || value.isBlank()) {
            throw new HistoryException(
                    HistoryException.Code.INVALID_ARGUMENT, "Missing required field: " + key);
        }
        return value;
    }

    public static long longValue(Map<String, Object> map, String key, long fallback) {
        Object value = map.get(key);
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            throw new HistoryException(
                    HistoryException.Code.INVALID_ARGUMENT, "Field " + key + " must be a number");
        }
    }

    public static int intValue(Map<String, Object> map, String key, int fallback) {
        return (int) longValue(map, key, fallback);
    }

    public static boolean boolValue(Map<String, Object> map, String key, boolean fallback) {
        Object value = map.get(key);
        if (value == null) {
            return fallback;
        }
        if (value instanceof Boolean bool) {
            return bool;
        }
        return Boolean.parseBoolean(String.valueOf(value));
    }

}
