package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Durable task in a matching partition backlog.
 */
public record MatchingTask(
        UUID namespaceId,
        String queueName,
        String partitionKey,
        UUID taskId,
        MatchingTaskKind kind,
        String routingKey,
        String payloadJson,
        MatchingTaskState state,
        Instant deliveryLeaseExpiresAt,
        Instant createdAt) {

    public enum MatchingTaskKind {
        WORKFLOW,
        ACTIVITY,
        QUERY
    }

    public enum MatchingTaskState {
        READY,
        DISPATCHED
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private UUID namespaceId;
        private String queueName;
        private String partitionKey;
        private UUID taskId;
        private MatchingTaskKind kind;
        private String routingKey;
        private String payloadJson = "{}";
        private MatchingTaskState state = MatchingTaskState.READY;
        private Instant deliveryLeaseExpiresAt;
        private Instant createdAt = Instant.now();

        public Builder namespaceId(UUID value) {
            this.namespaceId = value;
            return this;
        }

        public Builder queueName(String value) {
            this.queueName = value;
            return this;
        }

        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        public Builder taskId(UUID value) {
            this.taskId = value;
            return this;
        }

        public Builder kind(MatchingTaskKind value) {
            this.kind = value;
            return this;
        }

        public Builder routingKey(String value) {
            this.routingKey = value;
            return this;
        }

        public Builder payloadJson(String value) {
            this.payloadJson = value;
            return this;
        }

        public Builder state(MatchingTaskState value) {
            this.state = value;
            return this;
        }

        public Builder deliveryLeaseExpiresAt(Instant value) {
            this.deliveryLeaseExpiresAt = value;
            return this;
        }

        public Builder createdAt(Instant value) {
            this.createdAt = value;
            return this;
        }

        public MatchingTask build() {
            return new MatchingTask(
                    namespaceId,
                    queueName,
                    partitionKey,
                    taskId == null ? UUID.randomUUID() : taskId,
                    kind,
                    routingKey,
                    payloadJson,
                    state,
                    deliveryLeaseExpiresAt,
                    createdAt);
        }
    }
}
