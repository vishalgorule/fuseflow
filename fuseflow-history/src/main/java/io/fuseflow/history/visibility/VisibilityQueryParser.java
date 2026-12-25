package io.fuseflow.history.visibility;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityQuery.AttributeOp;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Parser for the M2 visibility query subset: AND-separated comparisons on built-in workflow fields
 * and registered search attributes. Raw SQL is never accepted.
 */
public final class VisibilityQueryParser {

    private VisibilityQueryParser() {
    }

    public static VisibilityQuery parse(
            String query, Map<String, SearchAttributeType> attributeTypes) {
        if (query == null || query.isBlank()) {
            return VisibilityQuery.all();
        }
        List<String> tokens = tokenize(query);
        VisibilityQuery.Builder builder = VisibilityQuery.builder();
        int index = 0;
        while (index < tokens.size()) {
            if (tokens.get(index).equalsIgnoreCase("AND")) {
                index++;
                continue;
            }
            if (tokens.get(index).equalsIgnoreCase("OR")) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "OR is not supported in visibility queries");
            }
            if (index + 2 >= tokens.size()) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Incomplete query clause near: " + tokens.get(index));
            }
            String field = tokens.get(index++);
            String operator = tokens.get(index++);
            String literal = tokens.get(index++);
            String value = unquote(literal);
            if (field.equalsIgnoreCase("ExecutionStatus")
                    || field.equalsIgnoreCase("WorkflowStatus")) {
                if (!operator.equals("=")) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Only = is supported for ExecutionStatus");
                }
                try {
                    builder.status(WorkflowStatus.valueOf(value.toUpperCase()));
                } catch (IllegalArgumentException e) {
                    throw new HistoryException(Code.INVALID_ARGUMENT, "Unknown status: " + value);
                }
            } else if (field.equalsIgnoreCase("WorkflowId")) {
                requireEquals(field, operator);
                builder.workflowId(value);
            } else if (field.equalsIgnoreCase("WorkflowType")) {
                requireEquals(field, operator);
                builder.workflowType(value);
            } else if (field.equalsIgnoreCase("TaskQueue")) {
                requireEquals(field, operator);
                builder.taskQueue(value);
            } else if (field.equalsIgnoreCase("StartTime")) {
                Instant instant = parseInstant(value);
                switch (operator) {
                    case "=" -> {
                        builder.startTimeFrom(instant);
                        builder.startTimeTo(instant);
                    }
                    case ">", ">=" -> builder.startTimeFrom(instant);
                    case "<", "<=" -> builder.startTimeTo(instant);
                    default -> throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Unsupported operator for StartTime: " + operator);
                }
            } else {
                SearchAttributeType type = attributeTypes.get(field);
                if (type == null) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Unregistered search attribute: " + field);
                }
                AttributeOp op = attributeOp(field, operator);
                builder.attribute(field, op, parseAttributeValue(type, value));
            }
            if (index < tokens.size() && !tokens.get(index).equalsIgnoreCase("AND")) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Expected AND near: " + tokens.get(index));
            }
        }
        return builder.build();
    }

    private static void requireEquals(String field, String operator) {
        if (!operator.equals("=")) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Only = is supported for " + field);
        }
    }

    private static AttributeOp attributeOp(String field, String operator) {
        return switch (operator) {
            case "=" -> AttributeOp.EQ;
            case ">" -> AttributeOp.GT;
            case ">=" -> AttributeOp.GTE;
            case "<" -> AttributeOp.LT;
            case "<=" -> AttributeOp.LTE;
            default -> throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unsupported operator for " + field + ": " + operator);
        };
    }

    private static AttributeValue parseAttributeValue(SearchAttributeType type, String value) {
        try {
            return switch (type) {
                case KEYWORD, KEYWORD_LIST -> AttributeValue.keyword(value);
                case TEXT -> AttributeValue.text(value);
                case INT -> AttributeValue.intValue(Long.parseLong(value));
                case DOUBLE -> AttributeValue.doubleValue(Double.parseDouble(value));
                case BOOL -> AttributeValue.bool(Boolean.parseBoolean(value));
                case DATETIME -> AttributeValue.datetime(Instant.parse(value));
            };
        } catch (RuntimeException e) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Invalid value for " + type + ": " + value);
        }
    }

    private static Instant parseInstant(String value) {
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException e) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Invalid start time, expected ISO instant: " + value);
        }
    }

    private static List<String> tokenize(String query) {
        List<String> tokens = new ArrayList<>();
        int i = 0;
        int length = query.length();
        while (i < length) {
            char c = query.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '\'') {
                StringBuilder token = new StringBuilder("'");
                i++;
                while (i < length) {
                    char next = query.charAt(i);
                    if (next == '\'') {
                        if (i + 1 < length && query.charAt(i + 1) == '\'') {
                            token.append('\'');
                            i += 2;
                            continue;
                        }
                        token.append('\'');
                        i++;
                        break;
                    }
                    token.append(next);
                    i++;
                }
                tokens.add(token.toString());
                continue;
            }
            int start = i;
            while (i < length && !Character.isWhitespace(query.charAt(i))) {
                i++;
            }
            tokens.add(query.substring(start, i));
        }
        return tokens;
    }

    private static String unquote(String token) {
        if (token.length() >= 2 && token.startsWith("'") && token.endsWith("'")) {
            return token.substring(1, token.length() - 1);
        }
        if (token.length() >= 2 && token.startsWith("\"") && token.endsWith("\"")) {
            return token.substring(1, token.length() - 1);
        }
        return token;
    }
}
