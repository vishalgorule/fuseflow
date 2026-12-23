package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Namespace registry entry. A namespace is the unit of isolation and capacity.
 */
public record Namespace(
        UUID namespaceId,
        String name,
        NamespaceStatus status,
        String description,
        String ownerEmail,
        int retentionDays,
        int apiRateLimitRps,
        int taskQueueRateLimitOps,
        boolean historyArchival,
        boolean visibilityArchival,
        String archivalUri,
        String replicationConfigJson,
        long version,
        Instant createdAt,
        Instant updatedAt) {

    public enum NamespaceStatus {
        REGISTERED,
        DEPRECATED,
        DELETING
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private UUID namespaceId;
        private String name;
        private NamespaceStatus status = NamespaceStatus.REGISTERED;
        private String description;
        private String ownerEmail;
        private int retentionDays = 30;
        private int apiRateLimitRps;
        private int taskQueueRateLimitOps;
        private boolean historyArchival;
        private boolean visibilityArchival;
        private String archivalUri;
        private String replicationConfigJson;
        private long version;
        private Instant createdAt = Instant.now();
        private Instant updatedAt = Instant.now();

        public Builder namespaceId(UUID value) {
            this.namespaceId = value;
            return this;
        }

        public Builder name(String value) {
            this.name = value;
            return this;
        }

        public Builder status(NamespaceStatus value) {
            this.status = value;
            return this;
        }

        public Builder description(String value) {
            this.description = value;
            return this;
        }

        public Builder ownerEmail(String value) {
            this.ownerEmail = value;
            return this;
        }

        public Builder retentionDays(int value) {
            this.retentionDays = value;
            return this;
        }

        public Builder apiRateLimitRps(int value) {
            this.apiRateLimitRps = value;
            return this;
        }

        public Builder taskQueueRateLimitOps(int value) {
            this.taskQueueRateLimitOps = value;
            return this;
        }

        public Builder historyArchival(boolean value) {
            this.historyArchival = value;
            return this;
        }

        public Builder visibilityArchival(boolean value) {
            this.visibilityArchival = value;
            return this;
        }

        public Builder archivalUri(String value) {
            this.archivalUri = value;
            return this;
        }

        public Builder replicationConfigJson(String value) {
            this.replicationConfigJson = value;
            return this;
        }

        public Builder version(long value) {
            this.version = value;
            return this;
        }

        public Builder createdAt(Instant value) {
            this.createdAt = value;
            return this;
        }

        public Builder updatedAt(Instant value) {
            this.updatedAt = value;
            return this;
        }

        public Namespace build() {
            return new Namespace(
                    namespaceId,
                    name,
                    status,
                    description,
                    ownerEmail,
                    retentionDays,
                    apiRateLimitRps,
                    taskQueueRateLimitOps,
                    historyArchival,
                    visibilityArchival,
                    archivalUri,
                    replicationConfigJson,
                    version,
                    createdAt,
                    updatedAt);
        }
    }
}
