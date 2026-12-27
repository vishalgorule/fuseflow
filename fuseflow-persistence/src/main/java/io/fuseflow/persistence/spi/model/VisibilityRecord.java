package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.WorkflowStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Row in the eventual-consistency visibility index.
 */
public record VisibilityRecord(
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String workflowType,
        String taskQueue,
        WorkflowStatus status,
        Instant startTime,
        Instant closeTime,
        Instant executionTime,
        long historyLength,
        String memoJson,
        String parentWorkflowId,
        String rootWorkflowId,
        Instant updateTime) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private UUID namespaceId;
        private String workflowId;
        private UUID runId;
        private String workflowType;
        private String taskQueue;
        private WorkflowStatus status = WorkflowStatus.RUNNING;
        private Instant startTime;
        private Instant closeTime;
        private Instant executionTime;
        private long historyLength;
        private String memoJson;
        private String parentWorkflowId;
        private String rootWorkflowId;
        private Instant updateTime = Instant.now();

        public Builder namespaceId(UUID value) {
            this.namespaceId = value;
            return this;
        }

        public Builder workflowId(String value) {
            this.workflowId = value;
            return this;
        }

        public Builder runId(UUID value) {
            this.runId = value;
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

        public Builder status(WorkflowStatus value) {
            this.status = value;
            return this;
        }

        public Builder startTime(Instant value) {
            this.startTime = value;
            return this;
        }

        public Builder closeTime(Instant value) {
            this.closeTime = value;
            return this;
        }

        public Builder executionTime(Instant value) {
            this.executionTime = value;
            return this;
        }

        public Builder historyLength(long value) {
            this.historyLength = value;
            return this;
        }

        public Builder memoJson(String value) {
            this.memoJson = value;
            return this;
        }

        public Builder parentWorkflowId(String value) {
            this.parentWorkflowId = value;
            return this;
        }

        public Builder rootWorkflowId(String value) {
            this.rootWorkflowId = value;
            return this;
        }

        public Builder updateTime(Instant value) {
            this.updateTime = value;
            return this;
        }

        public VisibilityRecord build() {
            return new VisibilityRecord(
                    namespaceId,
                    workflowId,
                    runId,
                    workflowType,
                    taskQueue,
                    status,
                    startTime,
                    closeTime,
                    executionTime,
                    historyLength,
                    memoJson,
                    parentWorkflowId,
                    rootWorkflowId,
                    updateTime);
        }
    }
}
