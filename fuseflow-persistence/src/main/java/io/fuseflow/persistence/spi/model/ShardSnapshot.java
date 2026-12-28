package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.HistoryEvent;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.UUID;

/**
 * Consistent copy of all execution rows for one shard. Used by the shard move worker to copy a
 * shard between execution shard groups and to verify the copy.
 */
public record ShardSnapshot(
        int shardId,
        ShardState shardState,
        List<CurrentExecution> currentExecutions,
        List<ExecutionRecord> executions,
        List<HistoryRow> historyEvents,
        List<SnapshotRow> snapshots,
        List<RequestIdRecord> requestIds,
        List<ShardTask> shardTasks) {

    public record HistoryRow(
            UUID namespaceId, String workflowId, UUID runId, HistoryEvent event) {
    }

    public record SnapshotRow(
            UUID namespaceId, String workflowId, UUID runId, ExecutionSnapshot snapshot) {
    }

    /**
     * Row counts and a deterministic digest used to compare a source shard with its copy.
     */
    public ShardChecksum checksum() {
        MessageDigest digest = sha256();
        update(digest, "shard:" + shardId);
        update(digest, "state-present:" + (shardState != null));
        for (CurrentExecution row : currentExecutions) {
            update(
                    digest,
                    "current:"
                            + row.namespaceId()
                            + ":"
                            + row.workflowId()
                            + ":"
                            + row.runId()
                            + ":"
                            + row.status()
                            + ":"
                            + row.dbRecordVersion()
                            + ":"
                            + row.updatedAt());
        }
        for (ExecutionRecord row : executions) {
            update(
                    digest,
                    "execution:"
                            + row.namespaceId()
                            + ":"
                            + row.workflowId()
                            + ":"
                            + row.runId()
                            + ":"
                            + row.workflowType()
                            + ":"
                            + row.taskQueue()
                            + ":"
                            + row.status()
                            + ":"
                            + row.startTime()
                            + ":"
                            + row.closeTime()
                            + ":"
                            + row.executionTime()
                            + ":"
                            + row.nextEventId()
                            + ":"
                            + row.dbRecordVersion()
                            + ":"
                            + row.memoJson()
                            + ":"
                            + row.searchAttributesJson()
                            + ":"
                            + row.buildId()
                            + ":"
                            + row.parentWorkflowId()
                            + ":"
                            + row.rootWorkflowId()
                            + ":"
                            + row.requestId()
                            + ":"
                            + row.retentionDays());
        }
        for (HistoryRow row : historyEvents) {
            update(
                    digest,
                    "event:"
                            + row.namespaceId()
                            + ":"
                            + row.workflowId()
                            + ":"
                            + row.runId()
                            + ":"
                            + row.event().eventId()
                            + ":"
                            + row.event().eventTime()
                            + ":"
                            + row.event().eventType()
                            + ":"
                            + row.event().dataJson());
        }
        for (SnapshotRow row : snapshots) {
            update(
                    digest,
                    "snapshot:"
                            + row.namespaceId()
                            + ":"
                            + row.workflowId()
                            + ":"
                            + row.runId()
                            + ":"
                            + row.snapshot().snapshotEventId()
                            + ":"
                            + row.snapshot().stateJson()
                            + ":"
                            + row.snapshot().createdAt());
        }
        for (RequestIdRecord row : requestIds) {
            update(
                    digest,
                    "request:"
                            + row.namespaceId()
                            + ":"
                            + row.workflowId()
                            + ":"
                            + row.requestId()
                            + ":"
                            + row.runId()
                            + ":"
                            + row.createdAt());
        }
        for (ShardTask row : shardTasks) {
            update(
                    digest,
                    "task:"
                            + row.taskId()
                            + ":"
                            + row.kind()
                            + ":"
                            + row.type()
                            + ":"
                            + row.namespaceId()
                            + ":"
                            + row.workflowId()
                            + ":"
                            + row.runId()
                            + ":"
                            + row.visibilityTime()
                            + ":"
                            + row.payloadJson()
                            + ":"
                            + row.state()
                            + ":"
                            + row.attempt()
                            + ":"
                            + row.createdAt()
                            + ":"
                            + row.dedupeKey());
        }
        return new ShardChecksum(
                shardId,
                shardState == null ? 0 : 1,
                currentExecutions.size(),
                executions.size(),
                historyEvents.size(),
                snapshots.size(),
                shardTasks.size(),
                requestIds.size(),
                toHex(digest.digest()));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static void update(MessageDigest digest, String value) {
        digest.update((value == null ? "<null>" : value).getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
    }

    private static String toHex(byte[] bytes) {
        StringBuilder result = new StringBuilder(bytes.length * 2);
        for (byte value : bytes) {
            result.append(String.format("%02x", value));
        }
        return result.toString();
    }
}
