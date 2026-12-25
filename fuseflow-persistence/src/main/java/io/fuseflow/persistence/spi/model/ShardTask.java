package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Durable shard task produced by a history transition.
 */
public record ShardTask(
        Long taskId,
        int shardId,
        ShardTaskKind kind,
        String type,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        Instant visibilityTime,
        String payloadJson,
        ShardTaskState state,
        int attempt,
        Instant createdAt,
        String dedupeKey) {

    public enum ShardTaskKind {
        TRANSFER,
        TIMER,
        VISIBILITY,
        REPLICATION
    }

    public enum ShardTaskState {
        READY,
        DONE,
        FAILED
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private Long taskId;
        private int shardId;
        private ShardTaskKind kind;
        private String type;
        private UUID namespaceId;
        private String workflowId;
        private UUID runId;
        private Instant visibilityTime = Instant.now();
        private String payloadJson = "{}";
        private ShardTaskState state = ShardTaskState.READY;
        private int attempt;
        private Instant createdAt = Instant.now();
        private String dedupeKey;

        public Builder taskId(Long value) {
            this.taskId = value;
            return this;
        }

        public Builder shardId(int value) {
            this.shardId = value;
            return this;
        }

        public Builder kind(ShardTaskKind value) {
            this.kind = value;
            return this;
        }

        public Builder type(String value) {
            this.type = value;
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

        public Builder visibilityTime(Instant value) {
            this.visibilityTime = value;
            return this;
        }

        public Builder payloadJson(String value) {
            this.payloadJson = value;
            return this;
        }

        public Builder state(ShardTaskState value) {
            this.state = value;
            return this;
        }

        public Builder attempt(int value) {
            this.attempt = value;
            return this;
        }

        public Builder createdAt(Instant value) {
            this.createdAt = value;
            return this;
        }

        public Builder dedupeKey(String value) {
            this.dedupeKey = value;
            return this;
        }

        public ShardTask build() {
            return new ShardTask(
                    taskId,
                    shardId,
                    kind,
                    type,
                    namespaceId,
                    workflowId,
                    runId,
                    visibilityTime,
                    payloadJson,
                    state,
                    attempt,
                    createdAt,
                    dedupeKey);
        }
    }
}
