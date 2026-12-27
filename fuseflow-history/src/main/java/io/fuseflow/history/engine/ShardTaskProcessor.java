package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.history.visibility.SearchAttributes;
import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.contracts.matching.ActivityTaskRequest;
import io.fuseflow.contracts.matching.WorkflowTaskRequest;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.VisibilityRecord;
import io.fuseflow.contracts.model.WorkflowStatus;

import java.util.LinkedHashMap;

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
    private final RetentionHandler retentionHandler;

    ShardTaskProcessor(HistorySupport support, RetentionHandler retentionHandler) {
        this.support = support;
        this.retentionHandler = retentionHandler;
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
                                    Set.of(
                                            ShardTaskKind.TRANSFER,
                                            ShardTaskKind.VISIBILITY,
                                            ShardTaskKind.TIMER),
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
                case TIMER -> processTimerTask(task);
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
            case EventTypes.SHARD_TASK_ADD_WORKFLOW_TASK -> {
                String queueName = Json.requiredString(payload, HistoryFields.TASK_QUEUE);
                long scheduledEventId =
                        Json.longValue(payload, HistoryFields.SCHEDULED_EVENT_ID, 0);
                int attempt = Json.intValue(payload, HistoryFields.ATTEMPT, 1);
                String stickyQueueName =
                        Json.string(payload, HistoryFields.STICKY_QUEUE_NAME);
                long stickyTimeoutMs =
                        Json.longValue(
                                payload,
                                HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS,
                                HistorySupport.DEFAULT_STICKY_TIMEOUT_MS);
                support.matching()
                        .enqueueWorkflowTask(
                                new WorkflowTaskRequest(
                                        task.namespaceId(),
                                        queueName,
                                        task.workflowId(),
                                        task.runId(),
                                        scheduledEventId,
                                        attempt,
                                        stickyQueueName,
                                        stickyTimeoutMs,
                                        Json.longValue(
                                                payload,
                                                HistoryFields.PREVIOUS_STARTED_EVENT_ID,
                                                0),
                                        Json.longValue(
                                                payload,
                                                HistoryFields.WORKFLOW_TASK_TIMEOUT_MS,
                                                HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS),
                                        Json.string(payload, HistoryFields.BUILD_ID)));
                if (stickyQueueName != null && !stickyQueueName.isBlank()) {
                    appendStickyScheduleToStartTimer(
                            task, scheduledEventId, attempt, stickyTimeoutMs);
                }
            }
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
                                    Json.string(payload, HistoryFields.RETRY_POLICY_JSON),
                                    Json.longValue(
                                            payload,
                                            HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS,
                                            0),
                                    Json.string(payload, HistoryFields.IDEMPOTENCY_KEY)));
            case EventTypes.SHARD_TASK_START_CHILD -> childWorkflows().handleStartChildTask(task);
            case EventTypes.SHARD_TASK_NOTIFY_PARENT -> childWorkflows().handleNotifyParentTask(task);
            case EventTypes.SHARD_TASK_PARENT_CLOSE -> childWorkflows().handleParentCloseTask(task);
            case EventTypes.SHARD_TASK_SIGNAL_EXTERNAL -> handleExternalSignal(task, payload);
            case EventTypes.SHARD_TASK_CANCEL_EXTERNAL -> handleExternalCancel(task, payload);
            default -> throw new IllegalStateException("Unknown transfer task type: " + task.type());
        }
    }

    private void handleExternalSignal(ShardTask task, Map<String, Object> payload) {
        try {
            new SignalWorkflowHandler(support)
                    .signal(
                            new io.fuseflow.contracts.model.SignalWorkflowRequest(
                                    task.namespaceId(),
                                    Json.requiredString(payload, HistoryFields.WORKFLOW_ID),
                                    null,
                                    Json.requiredString(payload, HistoryFields.SIGNAL_NAME),
                                    payload.get(HistoryFields.INPUT),
                                    Json.string(payload, HistoryFields.REQUEST_ID),
                                    Json.string(payload, HistoryFields.IDENTITY)));
        } catch (HistoryException e) {
            if (e.code() != io.fuseflow.contracts.error.HistoryException.Code.NOT_FOUND
                    && e.code()
                            != io.fuseflow.contracts.error.HistoryException.Code.FAILED_PRECONDITION) {
                throw e;
            }
        }
    }

    private void handleExternalCancel(ShardTask task, Map<String, Object> payload) {
        try {
            new SignalWorkflowHandler(support)
                    .requestCancel(
                            task.namespaceId(),
                            Json.requiredString(payload, HistoryFields.WORKFLOW_ID),
                            null,
                            Json.string(payload, HistoryFields.CAUSE),
                            Json.string(payload, HistoryFields.IDENTITY));
        } catch (HistoryException e) {
            if (e.code() != io.fuseflow.contracts.error.HistoryException.Code.NOT_FOUND) {
                throw e;
            }
        }
    }

    private void processTimerTask(ShardTask task) {
        switch (task.type()) {
            case EventTypes.SHARD_TASK_WORKFLOW_TASK_TIMEOUT ->
                    workflowTasks().handleStartToCloseTimeoutTimer(task);
            case EventTypes.SHARD_TASK_STICKY_TIMEOUT ->
                    workflowTasks().handleStickyTimeoutTimer(task);
            case EventTypes.SHARD_TASK_ACTIVITY_TIMEOUT ->
                    activityTasks().handleTimeoutTimer(task);
            case EventTypes.SHARD_TASK_ACTIVITY_RETRY ->
                    activityTasks().handleRetryTimer(task);
            case EventTypes.SHARD_TASK_TIMER_FIRE -> timerHandler().handleTimerFire(task);
            case EventTypes.SHARD_TASK_RUN_TIMEOUT -> timerHandler().handleRunTimeout(task);
            case EventTypes.SHARD_TASK_RETENTION -> retentionHandler.handleRetentionTimer(task);
            default -> throw new IllegalStateException("Unknown timer task type: " + task.type());
        }
    }

    private void appendStickyScheduleToStartTimer(
            ShardTask transfer, long scheduledEventId, int attempt, long stickyTimeoutMs) {
        Instant now = support.now();
        Map<String, Object> timerPayload = new java.util.LinkedHashMap<>();
        timerPayload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        timerPayload.put(HistoryFields.ATTEMPT, attempt);
        timerPayload.put(HistoryFields.TIMEOUT_TYPE, EventTypes.TIMEOUT_SCHEDULE_TO_START);
        ShardTask timer =
                ShardTask.builder()
                        .shardId(transfer.shardId())
                        .kind(ShardTaskKind.TIMER)
                        .type(EventTypes.SHARD_TASK_STICKY_TIMEOUT)
                        .namespaceId(transfer.namespaceId())
                        .workflowId(transfer.workflowId())
                        .runId(transfer.runId())
                        .visibilityTime(now.plusMillis(stickyTimeoutMs))
                        .payloadJson(Json.write(timerPayload))
                        .createdAt(now)
                        .dedupeKey(
                                "timer:wf:sticky:"
                                        + transfer.runId()
                                        + ":"
                                        + scheduledEventId
                                        + ":"
                                        + attempt)
                        .build();
        support.executionStore().appendShardTasks(transfer.shardId(), List.of(timer));
    }

    private WorkflowTaskHandler workflowTasks() {
        return new WorkflowTaskHandler(support);
    }

    private ActivityTaskHandler activityTasks() {
        return new ActivityTaskHandler(support);
    }

    private TimerHandler timerHandler() {
        return new TimerHandler(support);
    }

    private ChildWorkflowHandler childWorkflows() {
        return new ChildWorkflowHandler(support);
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
        if (execution.searchAttributesJson() != null
                && !execution.searchAttributesJson().isBlank()) {
            Map<String, Object> raw = Json.readMap(execution.searchAttributesJson());
            Map<String, AttributeValue> typed =
                    SearchAttributes.validateAndConvert(
                            raw, support.metadataStore().listSearchAttributes());
            if (!typed.isEmpty()) {
                support.visibilityStore()
                        .upsertSearchAttributes(
                                execution.namespaceId(),
                                execution.workflowId(),
                                execution.runId(),
                                typed);
            }
        }
    }
}
