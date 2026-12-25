package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.matching.ActivityTaskRequest;
import io.fuseflow.history.matching.WorkflowTaskRequest;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.VisibilityRecord;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Processes shard tasks owned by this node: transfer tasks enqueue matching tasks, and visibility
 * tasks upsert the visibility record from the execution state.
 */
final class ShardTaskProcessor {

    private static final Logger log = LoggerFactory.getLogger(ShardTaskProcessor.class);
    private static final int SHARD_TASK_BATCH_SIZE = 20;
    private static final long MAX_RETRY_DELAY_SECONDS = 60;

    private final HistorySupport support;

    ShardTaskProcessor(HistorySupport support) {
        this.support = support;
    }

    void processAll() {
        for (Integer shardId : List.copyOf(support.shards().ownedShards().keySet())) {
            process(shardId);
        }
    }

    int process(int shardId) {
        List<ShardTask> tasks;
        try {
            tasks =
                    support.executionStore()
                            .pollShardTasks(
                                    shardId,
                                    Set.of(ShardTaskKind.TRANSFER, ShardTaskKind.VISIBILITY),
                                    support.now(),
                                    SHARD_TASK_BATCH_SIZE);
        } catch (StoreException.Fenced e) {
            support.shards().release(shardId);
            return 0;
        }
        int processed = 0;
        for (ShardTask task : tasks) {
            if (handle(task)) {
                processed++;
            }
        }
        return processed;
    }

    private boolean handle(ShardTask task) {
        try {
            switch (task.kind()) {
                case TRANSFER -> processTransferTask(task);
                case VISIBILITY -> upsertVisibility(task);
                default -> throw new IllegalStateException(
                        "Unsupported shard task kind: " + task.kind());
            }
            support.executionStore().completeShardTask(task.shardId(), task.taskId(), null);
            return true;
        } catch (StoreException.Fenced e) {
            support.shards().release(task.shardId());
            return false;
        } catch (RuntimeException e) {
            if (isPermanentFailure(e)) {
                log.error(
                        "Shard task failed permanently: shard={} taskId={} type={} attempt={}",
                        task.shardId(),
                        task.taskId(),
                        task.type(),
                        task.attempt(),
                        e);
                try {
                    support.executionStore().failShardTask(task.shardId(), task.taskId());
                } catch (RuntimeException failError) {
                    log.error(
                            "Failed to mark shard task failed: shard={} taskId={}",
                            task.shardId(),
                            task.taskId(),
                            failError);
                }
                return false;
            }
            long delaySeconds =
                    Math.min(MAX_RETRY_DELAY_SECONDS, 1L << Math.min(task.attempt(), 6));
            // Transient shard task failures retry until accepted, with capped backoff.
            log.warn(
                    "Shard task failed, will retry: shard={} taskId={} type={} attempt={} retryInSeconds={}",
                    task.shardId(),
                    task.taskId(),
                    task.type(),
                    task.attempt(),
                    delaySeconds,
                    e);
            try {
                support.executionStore()
                        .completeShardTask(
                                task.shardId(),
                                task.taskId(),
                                support.now().plusSeconds(delaySeconds));
            } catch (RuntimeException retryError) {
                log.warn(
                        "Failed to schedule shard task retry: shard={} taskId={}",
                        task.shardId(),
                        task.taskId(),
                        retryError);
            }
            return false;
        }
    }

    private static boolean isPermanentFailure(RuntimeException e) {
        return e instanceof HistoryException
                || e instanceof IllegalArgumentException
                || e instanceof IllegalStateException
                || e instanceof StoreException.InvalidArgument
                || e instanceof StoreException.NotFound;
    }

    private void processTransferTask(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        switch (task.type()) {
            case EventTypes.SHARD_TASK_ADD_WORKFLOW_TASK -> support.matching()
                    .enqueueWorkflowTask(
                            new WorkflowTaskRequest(
                                    task.namespaceId(),
                                    Json.requiredString(payload, HistoryFields.TASK_QUEUE),
                                    task.workflowId(),
                                    task.runId(),
                                    Json.longValue(payload, HistoryFields.SCHEDULED_EVENT_ID, 0),
                                    Json.intValue(payload, HistoryFields.ATTEMPT, 1)));
            case EventTypes.SHARD_TASK_ADD_ACTIVITY_TASK -> support.matching()
                    .enqueueActivityTask(
                            new ActivityTaskRequest(
                                    task.namespaceId(),
                                    Json.requiredString(payload, HistoryFields.TASK_QUEUE),
                                    task.workflowId(),
                                    task.runId(),
                                    Json.string(payload, HistoryFields.WORKFLOW_TYPE),
                                    Json.requiredString(payload, HistoryFields.ACTIVITY_ID),
                                    Json.requiredString(payload, HistoryFields.ACTIVITY_TYPE),
                                    payload.get(HistoryFields.INPUT),
                                    Json.longValue(payload, HistoryFields.SCHEDULED_EVENT_ID, 0),
                                    Json.intValue(payload, HistoryFields.ATTEMPT, 1),
                                    Json.longValue(
                                            payload,
                                            HistoryFields.START_TO_CLOSE_TIMEOUT_MS,
                                            HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS),
                                    Json.longValue(
                                            payload, HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, 0),
                                    Json.longValue(payload, HistoryFields.HEARTBEAT_TIMEOUT_MS, 0),
                                    Json.string(payload, HistoryFields.RETRY_POLICY_JSON)));
            default -> throw new IllegalStateException("Unknown transfer task type: " + task.type());
        }
    }

    private void upsertVisibility(ShardTask task) {
        ExecutionLoad load =
                support.executionStore()
                        .loadExecution(
                                task.shardId(), task.namespaceId(), task.workflowId(), task.runId());
        if (load == null) {
            return;
        }
        ExecutionRecord execution = load.execution();
        Instant now = support.now();
        VisibilityRecord.Builder builder =
                VisibilityRecord.builder()
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .workflowType(execution.workflowType())
                        .taskQueue(execution.taskQueue())
                        .status(execution.status())
                        .startTime(execution.startTime())
                        .closeTime(execution.closeTime())
                        .executionTime(execution.executionTime())
                        .historyLength(Math.max(0, execution.nextEventId() - 1))
                        .memoJson(execution.memoJson())
                        .parentWorkflowId(execution.parentWorkflowId())
                        .rootWorkflowId(execution.rootWorkflowId())
                        .updateTime(now);
        if (execution.status() == WorkflowStatus.RUNNING) {
            support.visibilityStore().recordStarted(builder.build());
        } else {
            support.visibilityStore().recordClosed(builder.build());
        }
    }
}
