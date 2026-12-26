package io.fuseflow.sdk.workflow;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Options for an activity scheduled with {@link WorkflowContext#scheduleActivity}.
 */
public final class ActivityOptions {

    public static final Duration DEFAULT_START_TO_CLOSE_TIMEOUT = Duration.ofSeconds(300);

    private final String taskQueue;
    private final Duration startToCloseTimeout;
    private final Duration scheduleToCloseTimeout;
    private final Duration scheduleToStartTimeout;
    private final Duration heartbeatTimeout;
    private final Map<String, Object> retryPolicy;
    private final String idempotencyKey;

    private ActivityOptions(Builder builder) {
        this.taskQueue = builder.taskQueue;
        this.startToCloseTimeout = builder.startToCloseTimeout;
        this.scheduleToCloseTimeout = builder.scheduleToCloseTimeout;
        this.scheduleToStartTimeout = builder.scheduleToStartTimeout;
        this.heartbeatTimeout = builder.heartbeatTimeout;
        this.retryPolicy =
                builder.retryPolicy == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.retryPolicy));
        this.idempotencyKey = builder.idempotencyKey;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public static ActivityOptions defaults() {
        return newBuilder().build();
    }

    public String taskQueue() {
        return taskQueue;
    }

    public Duration startToCloseTimeout() {
        return startToCloseTimeout;
    }

    public Duration scheduleToCloseTimeout() {
        return scheduleToCloseTimeout;
    }

    public Duration scheduleToStartTimeout() {
        return scheduleToStartTimeout;
    }

    public Duration heartbeatTimeout() {
        return heartbeatTimeout;
    }

    public Map<String, Object> retryPolicy() {
        return retryPolicy;
    }

    public String idempotencyKey() {
        return idempotencyKey;
    }

    public static final class Builder {
        private String taskQueue;
        private Duration startToCloseTimeout = DEFAULT_START_TO_CLOSE_TIMEOUT;
        private Duration scheduleToCloseTimeout;
        private Duration scheduleToStartTimeout;
        private Duration heartbeatTimeout;
        private Map<String, Object> retryPolicy;
        private String idempotencyKey;

        public Builder taskQueue(String taskQueue) {
            this.taskQueue = taskQueue;
            return this;
        }

        public Builder startToCloseTimeout(Duration timeout) {
            this.startToCloseTimeout = timeout;
            return this;
        }

        public Builder scheduleToCloseTimeout(Duration timeout) {
            this.scheduleToCloseTimeout = timeout;
            return this;
        }

        public Builder scheduleToStartTimeout(Duration timeout) {
            this.scheduleToStartTimeout = timeout;
            return this;
        }

        public Builder heartbeatTimeout(Duration timeout) {
            this.heartbeatTimeout = timeout;
            return this;
        }

        public Builder retryPolicy(Map<String, Object> retryPolicy) {
            this.retryPolicy = retryPolicy;
            return this;
        }

        public Builder idempotencyKey(String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        public ActivityOptions build() {
            return new ActivityOptions(this);
        }
    }
}
