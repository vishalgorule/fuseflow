package io.fuseflow.history.visibility;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityQuery.AttributeOp;
import io.fuseflow.persistence.spi.model.VisibilityQuery.AttributePredicate;
import io.fuseflow.persistence.spi.model.VisibilityQuery.Expr;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Parser for the visibility query language. Supports built-in workflow fields and registered
 * search attributes with AND, OR, NOT, comparisons, IN, parentheses, and ORDER BY. Raw SQL is
 * never accepted.
 */
public final class VisibilityQueryParser {

    private VisibilityQueryParser() {
    }

    public static VisibilityQuery parse(
            String query, Map<String, SearchAttributeType> attributeTypes) {
        if (query == null || query.isBlank()) {
            return VisibilityQuery.all();
        }
        Map<String, SearchAttributeType> types =
                attributeTypes == null ? Map.of() : attributeTypes;
        Parser parser = new Parser(tokenize(query), types);
        Expr expression = parser.parseExpression();
        OrderBy orderBy = null;
        if (parser.matchKeyword("ORDER")) {
            parser.expectKeyword("BY");
            String field = parser.consume();
            boolean descending = false;
            if (parser.matchKeyword("DESC")) {
                descending = true;
            } else {
                parser.matchKeyword("ASC");
            }
            orderBy = orderBy(field, descending);
        }
        if (!parser.atEnd()) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unexpected token near: " + parser.consume());
        }
        VisibilityQuery.Builder builder = VisibilityQuery.builder().expression(expression).orderBy(orderBy);
        flatten(expression, types, builder);
        return builder.build();
    }

    private static OrderBy orderBy(String field, boolean descending) {
        return switch (field.toLowerCase()) {
            case "starttime" -> descending ? OrderBy.START_TIME_DESC : OrderBy.START_TIME_ASC;
            case "closetime" -> descending ? OrderBy.CLOSE_TIME_DESC : OrderBy.CLOSE_TIME_ASC;
            case "executiontime" -> descending ? OrderBy.EXECUTION_TIME_DESC : OrderBy.EXECUTION_TIME_ASC;
            case "historylength" -> descending ? OrderBy.HISTORY_LENGTH_DESC : OrderBy.HISTORY_LENGTH_ASC;
            case "workflowid" -> descending ? OrderBy.WORKFLOW_ID_DESC : OrderBy.WORKFLOW_ID_ASC;
            default -> throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unsupported ORDER BY field: " + field);
        };
    }

    /** Populates the legacy flat fields when the whole query is a simple AND chain. */
    private static void flatten(
            Expr expression, Map<String, SearchAttributeType> types, VisibilityQuery.Builder builder) {
        List<Expr> conjuncts = new ArrayList<>();
        if (!collectAnd(expression, conjuncts)) {
            return;
        }
        boolean startFromSet = false;
        boolean startToSet = false;
        for (Expr conjunct : conjuncts) {
            if (!(conjunct instanceof VisibilityQuery.Comparison comparison)) {
                return;
            }
            String field = comparison.field();
            AttributeOp op = comparison.op();
            AttributeValue value = comparison.value();
            if (field.equals("ExecutionStatus") || field.equals("WorkflowStatus")) {
                if (op != AttributeOp.EQ && op != AttributeOp.NE) {
                    return;
                }
                WorkflowStatus status = WorkflowStatus.valueOf(value.textValue());
                if (op == AttributeOp.EQ) {
                    builder.status(status);
                }
            } else if (field.equals("WorkflowId")) {
                if (op != AttributeOp.EQ) {
                    return;
                }
                builder.workflowId(value.textValue());
            } else if (field.equals("WorkflowType")) {
                if (op != AttributeOp.EQ) {
                    return;
                }
                builder.workflowType(value.textValue());
            } else if (field.equals("TaskQueue")) {
                if (op != AttributeOp.EQ) {
                    return;
                }
                builder.taskQueue(value.textValue());
            } else if (field.equals("StartTime")) {
                Instant instant = value.timeValue();
                switch (op) {
                    case EQ -> {
                        builder.startTimeFrom(instant);
                        builder.startTimeTo(instant);
                        startFromSet = true;
                        startToSet = true;
                    }
                    case GT -> {
                        builder.startTimeFrom(instant);
                        startFromSet = true;
                    }
                    case GTE -> {
                        builder.startTimeFrom(instant);
                        startFromSet = true;
                    }
                    case LT, LTE -> {
                        builder.startTimeTo(instant);
                        startToSet = true;
                    }
                    default -> {
                        return;
                    }
                }
            } else if (types.containsKey(field)) {
                if (value == null) {
                    return;
                }
                builder.attribute(field, op, value);
            } else {
                return;
            }
        }
        if (!startFromSet) {
            // Keep whatever the parser did not set.
        }
        if (!startToSet) {
            // Keep whatever the parser did not set.
        }
    }

    private static boolean collectAnd(Expr expression, List<Expr> out) {
        if (expression instanceof VisibilityQuery.And and) {
            return collectAnd(and.left(), out) && collectAnd(and.right(), out);
        }
        if (expression instanceof VisibilityQuery.Or
                || expression instanceof VisibilityQuery.Not
                || expression instanceof VisibilityQuery.In) {
            return false;
        }
        out.add(expression);
        return true;
    }

    private static final class Parser {
        private final List<String> tokens;
        private final Map<String, SearchAttributeType> types;
        private int index;

        private Parser(List<String> tokens, Map<String, SearchAttributeType> types) {
            this.tokens = tokens;
            this.types = types;
        }

        private boolean atEnd() {
            return index >= tokens.size();
        }

        private String consume() {
            if (atEnd()) {
                throw new HistoryException(Code.INVALID_ARGUMENT, "Unexpected end of query");
            }
            return tokens.get(index++);
        }

        private String peek() {
            return atEnd() ? null : tokens.get(index);
        }

        private boolean matchKeyword(String keyword) {
            if (!atEnd() && tokens.get(index).equalsIgnoreCase(keyword)) {
                index++;
                return true;
            }
            return false;
        }

        private void expectKeyword(String keyword) {
            if (!matchKeyword(keyword)) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Expected " + keyword + " near: " + peek());
            }
        }

        private Expr parseExpression() {
            return parseOr();
        }

        private Expr parseOr() {
            Expr left = parseAnd();
            while (matchKeyword("OR")) {
                Expr right = parseAnd();
                left = new VisibilityQuery.Or(left, right);
            }
            return left;
        }

        private Expr parseAnd() {
            Expr left = parseNot();
            while (matchKeyword("AND")) {
                Expr right = parseNot();
                left = new VisibilityQuery.And(left, right);
            }
            return left;
        }

        private Expr parseNot() {
            if (matchKeyword("NOT")) {
                return new VisibilityQuery.Not(parseNot());
            }
            return parsePrimary();
        }

        private Expr parsePrimary() {
            if (!atEnd() && "(".equals(peek())) {
                index++;
                Expr inner = parseExpression();
                if (atEnd() || !")".equals(peek())) {
                    throw new HistoryException(Code.INVALID_ARGUMENT, "Missing closing parenthesis");
                }
                index++;
                return inner;
            }
            String fieldToken = consume();
            String field = canonicalField(fieldToken);
            if (matchKeyword("IN")) {
                if (atEnd() || !"(".equals(peek())) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Expected ( after IN for " + field);
                }
                index++;
                List<AttributeValue> values = new ArrayList<>();
                do {
                    values.add(parseValue(field, consume()));
                } while (matchToken(","));
                if (atEnd() || !")".equals(peek())) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Missing closing parenthesis after IN list");
                }
                index++;
                if (values.isEmpty()) {
                    throw new HistoryException(Code.INVALID_ARGUMENT, "IN list must not be empty");
                }
                return new VisibilityQuery.In(field, values);
            }
            String operatorToken = consume();
            AttributeOp op = attributeOp(field, operatorToken);
            String literal = consume();
            return new VisibilityQuery.Comparison(field, op, parseValue(field, literal));
        }

        private boolean matchToken(String token) {
            if (!atEnd() && tokens.get(index).equals(token)) {
                index++;
                return true;
            }
            return false;
        }

        private String canonicalField(String token) {
            for (String builtIn : SearchAttributes.BUILT_IN_FIELDS) {
                if (builtIn.equalsIgnoreCase(token)) {
                    return "WorkflowStatus".equals(builtIn) || "ExecutionStatus".equals(builtIn)
                            ? "ExecutionStatus"
                            : builtIn;
                }
            }
            if (types.containsKey(token)) {
                return token;
            }
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unregistered search attribute: " + token);
        }

        private AttributeOp attributeOp(String field, String operator) {
            return switch (operator) {
                case "=" -> AttributeOp.EQ;
                case "!=", "<>" -> AttributeOp.NE;
                case ">" -> AttributeOp.GT;
                case ">=" -> AttributeOp.GTE;
                case "<" -> AttributeOp.LT;
                case "<=" -> AttributeOp.LTE;
                default -> throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Unsupported operator for " + field + ": " + operator);
            };
        }

        private AttributeValue parseValue(String field, String literal) {
            String value = unquote(literal);
            if (field.equals("ExecutionStatus")) {
                try {
                    return AttributeValue.keyword(WorkflowStatus.valueOf(value.toUpperCase()).name());
                } catch (IllegalArgumentException e) {
                    throw new HistoryException(Code.INVALID_ARGUMENT, "Unknown status: " + value);
                }
            }
            if (field.equals("WorkflowId")
                    || field.equals("RunId")
                    || field.equals("WorkflowType")
                    || field.equals("TaskQueue")) {
                return AttributeValue.keyword(value);
            }
            if (field.equals("StartTime")
                    || field.equals("CloseTime")
                    || field.equals("ExecutionTime")) {
                try {
                    return AttributeValue.datetime(Instant.parse(value));
                } catch (DateTimeParseException e) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Invalid time value for " + field + ": " + value);
                }
            }
            if (field.equals("HistoryLength")) {
                try {
                    return AttributeValue.intValue(Long.parseLong(value));
                } catch (NumberFormatException e) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Invalid number for HistoryLength: " + value);
                }
            }
            SearchAttributeType type = types.get(field);
            return SearchAttributes.convert(field, type, rawValue(literal, value, type));
        }

        private Object rawValue(String literal, String unquoted, SearchAttributeType type) {
            boolean quoted = !literal.equals(unquoted);
            if (type == SearchAttributeType.KEYWORD_LIST) {
                return List.of(unquoted);
            }
            if (quoted) {
                return unquoted;
            }
            return switch (type) {
                case KEYWORD, TEXT -> unquoted;
                case KEYWORD_LIST -> List.of(unquoted);
                case INT -> parseLong(unquoted, type);
                case DOUBLE -> parseDouble(unquoted, type);
                case BOOL -> Boolean.parseBoolean(unquoted);
                case DATETIME -> unquoted;
            };
        }

        private long parseLong(String value, SearchAttributeType type) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException e) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Invalid value for " + type + ": " + value);
            }
        }

        private double parseDouble(String value, SearchAttributeType type) {
            try {
                return Double.parseDouble(value);
            } catch (NumberFormatException e) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Invalid value for " + type + ": " + value);
            }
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
            if (c == '\'' || c == '"') {
                char quote = c;
                StringBuilder token = new StringBuilder();
                token.append(quote);
                i++;
                boolean closed = false;
                while (i < length) {
                    char next = query.charAt(i);
                    if (next == quote) {
                        if (i + 1 < length && query.charAt(i + 1) == quote) {
                            token.append(quote);
                            i += 2;
                            continue;
                        }
                        token.append(quote);
                        i++;
                        closed = true;
                        break;
                    }
                    token.append(next);
                    i++;
                }
                if (!closed) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Unterminated string literal in query");
                }
                tokens.add(token.toString());
                continue;
            }
            if (c == '(' || c == ')' || c == ',') {
                tokens.add(String.valueOf(c));
                i++;
                continue;
            }
            if (c == '<' || c == '>' || c == '=' || c == '!') {
                if (i + 1 < length) {
                    char next = query.charAt(i + 1);
                    if (next == '=' || (c == '<' && next == '>')) {
                        tokens.add(query.substring(i, i + 2));
                        i += 2;
                        continue;
                    }
                }
                if (c == '!') {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Unexpected operator near: " + query.substring(i));
                }
                tokens.add(String.valueOf(c));
                i++;
                continue;
            }
            int start = i;
            while (i < length) {
                char next = query.charAt(i);
                if (Character.isWhitespace(next)
                        || next == '('
                        || next == ')'
                        || next == ','
                        || next == '='
                        || next == '<'
                        || next == '>'
                        || next == '!') {
                    break;
                }
                i++;
            }
            tokens.add(query.substring(start, i));
        }
        return tokens;
    }

    private static String unquote(String token) {
        if (token.length() >= 2
                && ((token.startsWith("'") && token.endsWith("'"))
                        || (token.startsWith("\"") && token.endsWith("\"")))) {
            return token.substring(1, token.length() - 1);
        }
        return token;
    }
}
