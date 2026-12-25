package io.fuseflow.sdk.replay;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * JSON conversion and deterministic comparison helpers for replay.
 */
final class JsonSupport {

    private static final ObjectMapper MAPPER = JsonMapper.shared();

    private JsonSupport() {
    }

    static Object jsonValue(Object value) {
        if (value == null) {
            return null;
        }
        return MAPPER.readValue(MAPPER.writeValueAsString(value), Object.class);
    }

    static <T> T convert(Object value, Class<T> type) {
        if (value == null) {
            return null;
        }
        return MAPPER.readValue(MAPPER.writeValueAsString(value), type);
    }

    static Map<String, Object> readMap(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        Object value = MAPPER.readValue(json, Object.class);
        if (!(value instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("Expected a JSON object");
        }
        Map<String, Object> result = new java.util.LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            result.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        return result;
    }

    static boolean deepEquals(Object left, Object right) {
        return canonical(left).equals(canonical(right));
    }

    private static Object canonical(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> sorted = new TreeMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                sorted.put(String.valueOf(entry.getKey()), canonical(entry.getValue()));
            }
            return sorted;
        }
        if (value instanceof List<?> list) {
            List<Object> result = new ArrayList<>(list.size());
            for (Object item : list) {
                result.add(canonical(item));
            }
            return result;
        }
        if (value instanceof Map.Entry<?, ?> entry) {
            return Collections.singletonMap(
                    String.valueOf(entry.getKey()), canonical(entry.getValue()));
        }
        return value;
    }
}
