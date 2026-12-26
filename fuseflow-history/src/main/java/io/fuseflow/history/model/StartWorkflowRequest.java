package io.fuseflow.history.model;

import io.fuseflow.persistence.spi.model.CreateExecutionRequest.ConflictPolicy;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest.ReusePolicy;

import java.util.Map;
import java.util.UUID;

/**
 * Input for the start transition. Task queue and type names are not checked against any registry.
 */
public record StartWorkflowRequest(
        UUID namespaceId,
        String workflowId,
        String workflowType,
        String taskQueue,
        Object input,
        long workflowExecutionTimeoutMs,
        long workflowRunTimeoutMs,
        long workflowTaskTimeoutMs,
        String requestId,
        Map<String, Object> memo,
        Map<String, Object> searchAttributes,
        ReusePolicy reusePolicy,
        ConflictPolicy conflictPolicy,
        String identity,
        String buildId,
        String parentWorkflowId,
        UUID parentRunId,
        long parentInitiatedEventId,
        String parentClosePolicy,
        String rootWorkflowId) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private UUID namespaceId;
        private String workflowId;
        private String workflowType;
        private String taskQueue;
        private Object input;
        private long workflowExecutionTimeoutMs;
        private long workflowRunTimeoutMs;
        private long workflowTaskTimeoutMs = 10_000;
        private String requestId;
        private Map<String, Object> memo = Map.of();
        private Map<String, Object> searchAttributes = Map.of();
        private ReusePolicy reusePolicy = ReusePolicy.ALLOW_DUPLICATE;
        private ConflictPolicy conflictPolicy = ConflictPolicy.FAIL;
        private String identity;
        private String buildId;
        private String parentWorkflowId;
        private UUID parentRunId;
        private long parentInitiatedEventId;
        private String parentClosePolicy;
        private String rootWorkflowId;

        public Builder namespaceId(UUID value) {
            this.namespaceId = value;
            return this;
        }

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

        public Builder input(Object value) {
            this.input = value;
            return this;
        }

        public Builder workflowExecutionTimeoutMs(long value) {
            this.workflowExecutionTimeoutMs = value;
            return this;
        }

        public Builder workflowRunTimeoutMs(long value) {
            this.workflowRunTimeoutMs = value;
            return this;
        }

        public Builder workflowTaskTimeoutMs(long value) {
            this.workflowTaskTimeoutMs = value;
            return this;
        }

        public Builder requestId(String value) {
            this.requestId = value;
            return this;
        }

        public Builder memo(Map<String, Object> value) {
            this.memo = value == null ? Map.of() : value;
            return this;
        }

        public Builder searchAttributes(Map<String, Object> value) {
            this.searchAttributes = value == null ? Map.of() : value;
            return this;
        }

        public Builder reusePolicy(ReusePolicy value) {
            this.reusePolicy = value == null ? ReusePolicy.ALLOW_DUPLICATE : value;
            return this;
        }

        public Builder conflictPolicy(ConflictPolicy value) {
            this.conflictPolicy = value == null ? ConflictPolicy.FAIL : value;
            return this;
        }

        public Builder identity(String value) {
            this.identity = value;
            return this;
        }

        public Builder buildId(String value) {
            this.buildId = value;
            return this;
        }

        public Builder parentWorkflowId(String value) {
            this.parentWorkflowId = value;
            return this;
        }

        public Builder parentRunId(UUID value) {
            this.parentRunId = value;
            return this;
        }

        public Builder parentInitiatedEventId(long value) {
            this.parentInitiatedEventId = value;
            return this;
        }

        public Builder parentClosePolicy(String value) {
            this.parentClosePolicy = value;
            return this;
        }

        public Builder rootWorkflowId(String value) {
            this.rootWorkflowId = value;
            return this;
        }

        public StartWorkflowRequest build() {
            return new StartWorkflowRequest(
                    namespaceId,
                    workflowId,
                    workflowType,
                    taskQueue,
                    input,
                    workflowExecutionTimeoutMs,
                    workflowRunTimeoutMs,
                    workflowTaskTimeoutMs,
                    requestId,
                    memo,
                    searchAttributes,
                    reusePolicy,
                    conflictPolicy,
                    identity,
                    buildId,
                    parentWorkflowId,
                    parentRunId,
                    parentInitiatedEventId,
                    parentClosePolicy,
                    rootWorkflowId);
        }
    }
}
