package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Typed visibility query AST. Compiled by the backend, never raw SQL from a client.
 */
public record VisibilityQuery(
        String workflowId,
        String workflowType,
        String taskQueue,
        Set<WorkflowStatus> statuses,
        Instant startTimeFrom,
        Instant startTimeTo,
        List<AttributePredicate> attributes) {

    public VisibilityQuery {
        statuses = statuses == null ? Set.of() : Set.copyOf(statuses);
        attributes = attributes == null ? List.of() : List.copyOf(attributes);
    }

    public static VisibilityQuery all() {
        return new VisibilityQuery(null, null, null, Set.of(), null, null, List.of());
    }

    public static Builder builder() {
        return new Builder();
    }

    public enum AttributeOp {
        EQ,
        GT,
        GTE,
        LT,
        LTE
    }

    public record AttributePredicate(String name, AttributeOp op, AttributeValue value) {
    }

    public static final class Builder {
        private String workflowId;
        private String workflowType;
        private String taskQueue;
        private Set<WorkflowStatus> statuses = EnumSet.noneOf(WorkflowStatus.class);
        private Instant startTimeFrom;
        private Instant startTimeTo;
        private List<AttributePredicate> attributes = new ArrayList<>();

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

        public VisibilityQuery build() {
            return new VisibilityQuery(
                    workflowId, workflowType, taskQueue, statuses, startTimeFrom, startTimeTo, attributes);
        }
    }
}
