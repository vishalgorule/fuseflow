package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.HistoryEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * New run created atomically with the close of the previous run by continue-as-new or
 * parent-close actions. The old run event, snapshot, old tasks, and this run are committed in one
 * execution store transaction.
 */
public record ContinuedRun(
        int shardId,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String workflowType,
        String taskQueue,
        Instant startTime,
        Integer retentionDays,
        String memoJson,
        String searchAttributesJson,
        String buildId,
        String parentWorkflowId,
        String rootWorkflowId,
        List<HistoryEvent> events,
        List<ShardTask> tasks) {

    public ContinuedRun {
        events = events == null ? List.of() : List.copyOf(events);
        tasks = tasks == null ? List.of() : List.copyOf(tasks);
    }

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
        private Instant startTime = Instant.now();
        private Integer retentionDays;
        private String memoJson;
        private String searchAttributesJson;
        private String buildId;
        private String parentWorkflowId;
        private String rootWorkflowId;
        private List<HistoryEvent> events = new ArrayList<>();
        private List<ShardTask> tasks = new ArrayList<>();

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

        public Builder startTime(Instant value) {
            this.startTime = value;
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

        public Builder events(List<HistoryEvent> value) {
            this.events = new ArrayList<>(value);
            return this;
        }

        public Builder tasks(List<ShardTask> value) {
            this.tasks = new ArrayList<>(value);
            return this;
        }

        public ContinuedRun build() {
            return new ContinuedRun(
                    shardId,
                    namespaceId,
                    workflowId,
                    runId,
                    workflowType,
                    taskQueue,
                    startTime,
                    retentionDays,
                    memoJson,
                    searchAttributesJson,
                    buildId,
                    parentWorkflowId,
                    rootWorkflowId,
                    List.copyOf(events),
                    List.copyOf(tasks));
        }
    }
}
