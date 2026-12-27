package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.WorkflowStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Summary row for one workflow run.
 */
public record ExecutionRecord(
        int shardId,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String workflowType,
        String taskQueue,
        WorkflowStatus status,
        Instant startTime,
        Instant closeTime,
        Instant executionTime,
        long nextEventId,
        long dbRecordVersion,
        String memoJson,
        String searchAttributesJson,
        String buildId,
        String parentWorkflowId,
        String rootWorkflowId,
        String requestId,
        Integer retentionDays) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private int shardId;
        private UUID namespaceId;
        private String workflowId;
        private UUID runId;
        private String workflowType;
        private String taskQueue;
        private WorkflowStatus status = WorkflowStatus.RUNNING;
        private Instant startTime;
        private Instant closeTime;
        private Instant executionTime;
        private long nextEventId = 1;
        private long dbRecordVersion;
        private String memoJson;
        private String searchAttributesJson;
        private String buildId;
        private String parentWorkflowId;
        private String rootWorkflowId;
        private String requestId;
        private Integer retentionDays;

        public Builder shardId(int value) {
            this.shardId = value;
            return this;
        }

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

        public Builder nextEventId(long value) {
            this.nextEventId = value;
            return this;
        }

        public Builder dbRecordVersion(long value) {
            this.dbRecordVersion = value;
            return this;
        }

        public Builder memoJson(String value) {
            this.memoJson = value;
            return this;
        }

        public Builder searchAttributesJson(String value) {
            this.searchAttributesJson = value;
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

        public Builder rootWorkflowId(String value) {
            this.rootWorkflowId = value;
            return this;
        }

        public Builder requestId(String value) {
            this.requestId = value;
            return this;
        }

        public Builder retentionDays(Integer value) {
            this.retentionDays = value;
            return this;
        }

        public ExecutionRecord build() {
            return new ExecutionRecord(
                    shardId,
                    namespaceId,
                    workflowId,
                    runId,
                    workflowType,
                    taskQueue,
                    status,
                    startTime,
                    closeTime,
                    executionTime,
                    nextEventId,
                    dbRecordVersion,
                    memoJson,
                    searchAttributesJson,
                    buildId,
                    parentWorkflowId,
                    rootWorkflowId,
                    requestId,
                    retentionDays);
        }
    }
}
