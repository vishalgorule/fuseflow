package io.fuseflow.history.visibility;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Validates and converts raw JSON search attribute values against the registered cluster
 * attribute types. Unknown names and wrong value types are rejected with INVALID_ARGUMENT.
 */
public final class SearchAttributes {

    public static final Set<String> BUILT_IN_FIELDS =
            Set.of(
                    "WorkflowId",
                    "RunId",
                    "WorkflowType",
                    "TaskQueue",
                    "ExecutionStatus",
                    "WorkflowStatus",
                    "StartTime",
                    "CloseTime",
                    "ExecutionTime",
                    "HistoryLength");

    private SearchAttributes() {
    }

    public static void validateRegistration(String name, SearchAttributeType type) {
        if (name == null || name.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute name is required");
        }
        if (!name.matches("[A-Za-z][A-Za-z0-9_]{0,63}")) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT,
                    "Search attribute name must match [A-Za-z][A-Za-z0-9_]{0,63}");
        }
        if (BUILT_IN_FIELDS.stream().anyMatch(field -> field.equalsIgnoreCase(name))) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Search attribute is a built-in field: " + name);
        }
        if (type == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute type is required");
        }
    }

    public static Map<String, AttributeValue> validateAndConvert(
            Map<String, Object> raw, List<SearchAttribute> registered) {
        Map<String, AttributeValue> result = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) {
            return result;
        }
        Map<String, SearchAttributeType> types = new LinkedHashMap<>();
        if (registered != null) {
            for (SearchAttribute attribute : registered) {
                types.put(attribute.name(), attribute.type());
            }
        }
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            String name = entry.getKey();
            SearchAttributeType type = types.get(name);
            if (type == null) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Unregistered search attribute: " + name);
            }
            result.put(name, convert(name, type, entry.getValue()));
        }
        return result;
    }

    public static AttributeValue convert(
            String name, SearchAttributeType type, Object value) {
        if (value == null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Search attribute value must not be null: " + name);
        }
        try {
            return switch (type) {
                case KEYWORD -> AttributeValue.keyword(requireString(name, value));
                case TEXT -> AttributeValue.text(requireString(name, value));
                case KEYWORD_LIST -> AttributeValue.keywordList(requireStringList(name, value));
                case INT -> AttributeValue.intValue(requireLong(name, value));
                case DOUBLE -> AttributeValue.doubleValue(requireDouble(name, value));
                case BOOL -> AttributeValue.bool(requireBoolean(name, value));
                case DATETIME -> AttributeValue.datetime(requireInstant(name, value));
            };
        } catch (HistoryException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT,
                    "Invalid value for search attribute " + name + " of type " + type.wireName());
        }
    }

    private static String requireString(String name, Object value) {
        if (value instanceof String text) {
            return text;
        }
        throw invalid(name, "String");
    }

    private static List<String> requireStringList(String name, Object value) {
        if (!(value instanceof List<?> list)) {
            throw invalid(name, "KeywordList");
        }
        List<String> result = new ArrayList<>(list.size());
        for (Object item : list) {
            if (!(item instanceof String text)) {
                throw invalid(name, "KeywordList");
            }
            result.add(text);
        }
        return result;
    }

    private static long requireLong(String name, Object value) {
        if (value instanceof Number number) {
            double d = number.doubleValue();
            if (d != Math.rint(d)) {
                throw invalid(name, "Int");
            }
            return number.longValue();
        }
        if (value instanceof String text) {
            try {
                return Long.parseLong(text.trim());
            } catch (NumberFormatException e) {
                throw invalid(name, "Int");
            }
        }
        throw invalid(name, "Int");
    }

    private static double requireDouble(String name, Object value) {
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        if (value instanceof String text) {
            try {
                return Double.parseDouble(text.trim());
            } catch (NumberFormatException e) {
                throw invalid(name, "Double");
            }
        }
        throw invalid(name, "Double");
    }

    private static boolean requireBoolean(String name, Object value) {
        if (value instanceof Boolean bool) {
            return bool;
        }
        if (value instanceof String text) {
            if ("true".equalsIgnoreCase(text)) {
                return true;
            }
            if ("false".equalsIgnoreCase(text)) {
                return false;
            }
        }
        throw invalid(name, "Bool");
    }

    private static Instant requireInstant(String name, Object value) {
        if (value instanceof String text) {
            try {
                return Instant.parse(text);
            } catch (DateTimeParseException e) {
                throw invalid(name, "Datetime");
            }
        }
        if (value instanceof Number number) {
            return Instant.ofEpochMilli(number.longValue());
        }
        throw invalid(name, "Datetime");
    }

    private static HistoryException invalid(String name, String expected) {
        return new HistoryException(
                Code.INVALID_ARGUMENT,
                "Search attribute " + name + " must be of type " + expected);
    }
}
