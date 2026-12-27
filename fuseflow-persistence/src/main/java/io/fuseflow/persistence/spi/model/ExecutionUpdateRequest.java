package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.contracts.model.WorkflowStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Conditional transition write. Succeeds only if event and record versions and shard range match.
 */
public record ExecutionUpdateRequest(
        int shardId,
        long rangeId,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        long expectedNextEventId,
        long expectedRecordVersion,
        List<HistoryEvent> events,
        List<ShardTask> tasks,
        ExecutionSnapshot snapshot,
        WorkflowStatus closeStatus,
        Instant closeTime,
        String searchAttributesJson,
        ContinuedRun continuedRun,
        Integer retentionDays,
        String buildId) {

    public ExecutionUpdateRequest withBuildId(String value) {
        return new ExecutionUpdateRequest(
                shardId,
                rangeId,
                namespaceId,
                workflowId,
                runId,
                expectedNextEventId,
                expectedRecordVersion,
                events,
                tasks,
                snapshot,
                closeStatus,
                closeTime,
                searchAttributesJson,
                continuedRun,
                retentionDays,
                value);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private int shardId;
        private long rangeId;
        private UUID namespaceId;
        private String workflowId;
        private UUID runId;
        private long expectedNextEventId;
        private long expectedRecordVersion;
        private List<HistoryEvent> events = new ArrayList<>();
        private List<ShardTask> tasks = new ArrayList<>();
        private ExecutionSnapshot snapshot;
        private WorkflowStatus closeStatus;
        private Instant closeTime;
        private String searchAttributesJson;
        private ContinuedRun continuedRun;
        private Integer retentionDays;
        private String buildId;

        public Builder shardId(int value) {
            this.shardId = value;
            return this;
        }

        public Builder rangeId(long value) {
            this.rangeId = value;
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

        public Builder expectedNextEventId(long value) {
            this.expectedNextEventId = value;
            return this;
        }

        public Builder expectedRecordVersion(long value) {
            this.expectedRecordVersion = value;
            return this;
        }

        public Builder events(List<HistoryEvent> value) {
            this.events = new ArrayList<>(value);
            return this;
        }

        public Builder tasks(List<ShardTask> value) {
            this.tasks = new ArrayList<>(value);
            return this;
        }

        public Builder snapshot(ExecutionSnapshot value) {
            this.snapshot = value;
            return this;
        }

        public Builder closeStatus(WorkflowStatus value) {
            this.closeStatus = value;
            return this;
        }

        public Builder closeTime(Instant value) {
            this.closeTime = value;
            return this;
        }

        public Builder searchAttributesJson(String value) {
            this.searchAttributesJson = value;
            return this;
        }

        public Builder continuedRun(ContinuedRun value) {
            this.continuedRun = value;
            return this;
        }

        public Builder retentionDays(Integer value) {
            this.retentionDays = value;
            return this;
        }

        public Builder buildId(String value) {
            this.buildId = value;
            return this;
        }

        public ExecutionUpdateRequest build() {
            return new ExecutionUpdateRequest(
                    shardId,
                    rangeId,
                    namespaceId,
                    workflowId,
                    runId,
                    expectedNextEventId,
                    expectedRecordVersion,
                    List.copyOf(events),
                    List.copyOf(tasks),
                    snapshot,
                    closeStatus,
                    closeTime,
                    searchAttributesJson,
                    continuedRun,
                    retentionDays,
                    buildId);
        }
    }
}
