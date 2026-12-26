package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Task queue metadata. Created lazily on first use.
 */
public record TaskQueueMetadata(
        UUID namespaceId,
        String name,
        int partitionCount,
        Integer rateLimitOpsPerSec,
        String versioningJson,
        Instant createdAt,
        Instant lastUsedAt) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private UUID namespaceId;
        private String name;
        private int partitionCount = 4;
        private Integer rateLimitOpsPerSec;
        private String versioningJson;
        private Instant createdAt = Instant.now();
        private Instant lastUsedAt = Instant.now();

        public Builder namespaceId(UUID value) {
            this.namespaceId = value;
            return this;
        }

        public Builder name(String value) {
            this.name = value;
            return this;
        }

        public Builder partitionCount(int value) {
            this.partitionCount = value;
            return this;
        }

        public Builder rateLimitOpsPerSec(Integer value) {
            this.rateLimitOpsPerSec = value;
            return this;
        }

        public Builder versioningJson(String value) {
            this.versioningJson = value;
            return this;
        }

        public Builder createdAt(Instant value) {
            this.createdAt = value;
            return this;
        }

        public Builder lastUsedAt(Instant value) {
            this.lastUsedAt = value;
            return this;
        }

        public TaskQueueMetadata build() {
            if (partitionCount < 1 || partitionCount > 64) {
                throw new IllegalArgumentException("partitionCount must be in range 1..64");
            }
            return new TaskQueueMetadata(
                    namespaceId,
                    name,
                    partitionCount,
                    rateLimitOpsPerSec,
                    versioningJson,
                    createdAt,
                    lastUsedAt);
        }
    }
}
