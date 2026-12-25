package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Atomic execution start request.
 */
public record CreateExecutionRequest(
        int shardId,
        long rangeId,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String workflowType,
        String taskQueue,
        Instant startTime,
        String requestId,
        Integer retentionDays,
        String memoJson,
        String searchAttributesJson,
        String buildId,
        String parentWorkflowId,
        String rootWorkflowId,
        ConflictPolicy conflictPolicy,
        ReusePolicy reusePolicy,
        ExistingRunTermination terminateExisting,
        List<HistoryEvent> events,
        List<ShardTask> tasks) {

    public enum ConflictPolicy {
        FAIL,
        USE_EXISTING,
        TERMINATE_EXISTING
    }

    public enum ReusePolicy {
        ALLOW_DUPLICATE,
        ALLOW_DUPLICATE_FAILED_ONLY,
        REJECT_DUPLICATE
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
        private String workflowType;
        private String taskQueue;
        private Instant startTime = Instant.now();
        private String requestId;
        private Integer retentionDays;
        private String memoJson;
        private String searchAttributesJson;
        private String buildId;
        private String parentWorkflowId;
        private String rootWorkflowId;
        private ConflictPolicy conflictPolicy = ConflictPolicy.FAIL;
        private ReusePolicy reusePolicy = ReusePolicy.ALLOW_DUPLICATE;
        private ExistingRunTermination terminateExisting;
        private List<HistoryEvent> events = new ArrayList<>();
        private List<ShardTask> tasks = new ArrayList<>();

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

        public Builder workflowType(String value) {
            this.workflowType = value;
            return this;
        }

        public Builder taskQueue(String value) {
            this.taskQueue = value;
            return this;
        }

        public Builder startTime(Instant value) {
            this.startTime = value;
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

        public Builder conflictPolicy(ConflictPolicy value) {
            this.conflictPolicy = value;
            return this;
        }

        public Builder reusePolicy(ReusePolicy value) {
            this.reusePolicy = value;
            return this;
        }

        public Builder terminateExisting(ExistingRunTermination value) {
            this.terminateExisting = value;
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

        public CreateExecutionRequest build() {
            return new CreateExecutionRequest(
                    shardId,
                    rangeId,
                    namespaceId,
                    workflowId,
                    runId,
                    workflowType,
                    taskQueue,
                    startTime,
                    requestId,
                    retentionDays,
                    memoJson,
                    searchAttributesJson,
                    buildId,
                    parentWorkflowId,
                    rootWorkflowId,
                    conflictPolicy,
                    reusePolicy,
                    terminateExisting,
                    List.copyOf(events),
                    List.copyOf(tasks));
        }
    }
}
