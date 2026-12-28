package io.fuseflow.persistence.spi.model;

/**
 * Verification summary for one shard copy.
 */
public record ShardChecksum(
        int shardId,
        long shardStates,
        long currentExecutions,
        long executions,
        long historyEvents,
        long executionSnapshots,
        long shardTasks,
        long requestIds,
        String digest) {

    public boolean matches(ShardChecksum other) {
        return other != null
                && shardId == other.shardId
                && shardStates == other.shardStates
                && currentExecutions == other.currentExecutions
                && executions == other.executions
                && historyEvents == other.historyEvents
                && executionSnapshots == other.executionSnapshots
                && shardTasks == other.shardTasks
                && requestIds == other.requestIds
                && digest != null
                && digest.equals(other.digest);
    }
}
