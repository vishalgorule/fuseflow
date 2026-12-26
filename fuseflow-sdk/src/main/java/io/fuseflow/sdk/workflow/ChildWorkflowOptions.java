package io.fuseflow.sdk.workflow;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Options for a child workflow started with {@link WorkflowContext#startChildWorkflow}.
 */
public final class ChildWorkflowOptions {

    public enum ParentClosePolicy {
        TERMINATE,
        REQUEST_CANCEL,
        ABANDON
    }

    private final String workflowId;
    private final String taskQueue;
    private final ParentClosePolicy parentClosePolicy;
    private final Duration workflowRunTimeout;
    private final Duration workflowTaskTimeout;
    private final Map<String, Object> searchAttributes;
    private final Map<String, Object> memo;

    private ChildWorkflowOptions(Builder builder) {
        this.workflowId = builder.workflowId;
        this.taskQueue = builder.taskQueue;
        this.parentClosePolicy = builder.parentClosePolicy;
        this.workflowRunTimeout = builder.workflowRunTimeout;
        this.workflowTaskTimeout = builder.workflowTaskTimeout;
        this.searchAttributes =
                builder.searchAttributes == null
                        ? null
                        : Collections.unmodifiableMap(new LinkedHashMap<>(builder.searchAttributes));
        this.memo = builder.memo == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.memo));
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public static ChildWorkflowOptions defaults() {
        return newBuilder().build();
    }

    public String workflowId() {
        return workflowId;
    }

    public String taskQueue() {
        return taskQueue;
    }

    public ParentClosePolicy parentClosePolicy() {
        return parentClosePolicy;
    }

    public Duration workflowRunTimeout() {
        return workflowRunTimeout;
    }

    public Duration workflowTaskTimeout() {
        return workflowTaskTimeout;
    }

    public Map<String, Object> searchAttributes() {
        return searchAttributes;
    }

    public Map<String, Object> memo() {
        return memo;
    }

    public static final class Builder {
        private String workflowId;
        private String taskQueue;
        private ParentClosePolicy parentClosePolicy = ParentClosePolicy.TERMINATE;
        private Duration workflowRunTimeout;
        private Duration workflowTaskTimeout;
        private Map<String, Object> searchAttributes;
        private Map<String, Object> memo;

        public Builder workflowId(String workflowId) {
            this.workflowId = workflowId;
            return this;
        }

        public Builder taskQueue(String taskQueue) {
            this.taskQueue = taskQueue;
            return this;
        }

        public Builder parentClosePolicy(ParentClosePolicy policy) {
            this.parentClosePolicy = policy == null ? ParentClosePolicy.TERMINATE : policy;
            return this;
        }

        public Builder workflowRunTimeout(Duration timeout) {
            this.workflowRunTimeout = timeout;
            return this;
        }

        public Builder workflowTaskTimeout(Duration timeout) {
            this.workflowTaskTimeout = timeout;
            return this;
        }

        public Builder searchAttributes(Map<String, Object> searchAttributes) {
            this.searchAttributes = searchAttributes;
            return this;
        }

        public Builder memo(Map<String, Object> memo) {
            this.memo = memo;
            return this;
        }

        public ChildWorkflowOptions build() {
            return new ChildWorkflowOptions(this);
        }
    }
}
