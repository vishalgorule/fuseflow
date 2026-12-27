package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Schedule definition and last known firing state. The firing loop runs as a system workflow in
 * {@code fuseflow-system}; this row is the queryable registry used by the API.
 */
public record Schedule(
        UUID namespaceId,
        String scheduleId,
        String specJson,
        String actionJson,
        String overlapPolicy,
        long catchUpWindowMs,
        long jitterMs,
        boolean paused,
        Instant nextFireTime,
        Instant lastFireTime,
        long version,
        Instant createdAt,
        Instant updatedAt) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private UUID namespaceId;
        private String scheduleId;
        private String specJson;
        private String actionJson;
        private String overlapPolicy = "SKIP";
        private long catchUpWindowMs = 3_600_000L;
        private long jitterMs;
        private boolean paused;
        private Instant nextFireTime;
        private Instant lastFireTime;
        private long version;
        private Instant createdAt = Instant.now();
        private Instant updatedAt = Instant.now();

        public Builder namespaceId(UUID value) {
            this.namespaceId = value;
            return this;
        }

        public Builder scheduleId(String value) {
            this.scheduleId = value;
            return this;
        }

        public Builder specJson(String value) {
            this.specJson = value;
            return this;
        }

        public Builder actionJson(String value) {
            this.actionJson = value;
            return this;
        }

        public Builder overlapPolicy(String value) {
            this.overlapPolicy = value;
            return this;
        }

        public Builder catchUpWindowMs(long value) {
            this.catchUpWindowMs = value;
            return this;
        }

        public Builder jitterMs(long value) {
            this.jitterMs = value;
            return this;
        }

        public Builder paused(boolean value) {
            this.paused = value;
            return this;
        }

        public Builder nextFireTime(Instant value) {
            this.nextFireTime = value;
            return this;
        }

        public Builder lastFireTime(Instant value) {
            this.lastFireTime = value;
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

        public Schedule build() {
            return new Schedule(
                    namespaceId,
                    scheduleId,
                    specJson,
                    actionJson,
                    overlapPolicy,
                    catchUpWindowMs,
                    jitterMs,
                    paused,
                    nextFireTime,
                    lastFireTime,
                    version,
                    createdAt,
                    updatedAt);
        }
    }
}
