package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.WorkflowStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Typed visibility query AST. Compiled by the backend, never raw SQL from a client.
 *
 * <p>The flat fields are kept for the simple AND-only builder used by older callers. The
 * {@code expression} tree supports AND, OR, NOT, comparison, IN, and parentheses. When
 * {@code expression} is non-null the backend compiles the tree; otherwise it compiles the flat
 * fields.
 */
public record VisibilityQuery(
        String workflowId,
        String workflowType,
        String taskQueue,
        Set<WorkflowStatus> statuses,
        Instant startTimeFrom,
        Instant startTimeTo,
        List<AttributePredicate> attributes,
        Expr expression,
        OrderBy orderBy) {

    public VisibilityQuery {
        statuses = statuses == null ? Set.of() : Set.copyOf(statuses);
        attributes = attributes == null ? List.of() : List.copyOf(attributes);
    }

    public static VisibilityQuery all() {
        return new VisibilityQuery(null, null, null, Set.of(), null, null, List.of(), null, null);
    }

    public static Builder builder() {
        return new Builder();
    }

    public enum AttributeOp {
        EQ,
        NE,
        GT,
        GTE,
        LT,
        LTE
    }

    public record AttributePredicate(String name, AttributeOp op, AttributeValue value) {
    }

    /** Boolean expression node. */
    public sealed interface Expr permits Comparison, In, And, Or, Not {
    }

    public record Comparison(String field, AttributeOp op, AttributeValue value) implements Expr {
    }

    public record In(String field, List<AttributeValue> values) implements Expr {
        public In {
            values = values == null ? List.of() : List.copyOf(values);
        }
    }

    public record And(Expr left, Expr right) implements Expr {
    }

    public record Or(Expr left, Expr right) implements Expr {
    }

    public record Not(Expr operand) implements Expr {
    }

    public static final class Builder {
        private String workflowId;
        private String workflowType;
        private String taskQueue;
        private Set<WorkflowStatus> statuses = EnumSet.noneOf(WorkflowStatus.class);
        private Instant startTimeFrom;
        private Instant startTimeTo;
        private List<AttributePredicate> attributes = new ArrayList<>();
        private Expr expression;
        private OrderBy orderBy;

        public Builder workflowId(String value) {
            this.workflowId = value;
            return this;
        }

        public Builder workflowType(String value) {
            this.workflowType = value;
            return this;
        }

        public Builder taskQueue(String value) {
            this.taskQueue = value;
            return this;
        }

        public Builder statuses(Set<WorkflowStatus> value) {
            this.statuses = value;
            return this;
        }

        public Builder status(WorkflowStatus value) {
            this.statuses.add(value);
            return this;
        }

        public Builder startTimeFrom(Instant value) {
            this.startTimeFrom = value;
            return this;
        }

        public Builder startTimeTo(Instant value) {
            this.startTimeTo = value;
            return this;
        }

        public Builder attribute(String name, AttributeOp op, AttributeValue value) {
            this.attributes.add(new AttributePredicate(name, op, value));
            return this;
        }

        public Builder expression(Expr value) {
            this.expression = value;
            return this;
        }

        public Builder orderBy(OrderBy value) {
            this.orderBy = value;
            return this;
        }

        public VisibilityQuery build() {
            return new VisibilityQuery(
                    workflowId,
                    workflowType,
                    taskQueue,
                    statuses,
                    startTimeFrom,
                    startTimeTo,
                    attributes,
                    expression,
                    orderBy);
        }
    }
}
