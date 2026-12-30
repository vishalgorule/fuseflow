package io.fuseflow.history.engine;

import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;

/**
 * Signals that a polled matching task belongs to a shard owned by another history node.
 */
public final class PollForwardException extends RuntimeException {

    private final int shardId;
    private final MatchingTask task;
    private final PollWorkflowTaskRequest workflowRequest;
    private final PollActivityTaskRequest activityRequest;

    public PollForwardException(
            int shardId, MatchingTask task, PollWorkflowTaskRequest workflowRequest) {
        super("Shard is owned by another node: " + shardId);
        this.shardId = shardId;
        this.task = task;
        this.workflowRequest = workflowRequest;
        this.activityRequest = null;
    }

    public PollForwardException(
            int shardId, MatchingTask task, PollActivityTaskRequest activityRequest) {
        super("Shard is owned by another node: " + shardId);
        this.shardId = shardId;
        this.task = task;
        this.workflowRequest = null;
        this.activityRequest = activityRequest;
    }

    public int shardId() {
        return shardId;
    }

    public MatchingTask task() {
        return task;
    }

    public PollWorkflowTaskRequest workflowRequest() {
        return workflowRequest;
    }

    public PollActivityTaskRequest activityRequest() {
        return activityRequest;
    }
}
