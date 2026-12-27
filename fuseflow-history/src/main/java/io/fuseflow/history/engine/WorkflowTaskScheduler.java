package io.fuseflow.history.engine;

import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds the WorkflowTaskScheduled event and its transfer task for a run.
 */
final class WorkflowTaskScheduler {

    private WorkflowTaskScheduler() {
    }

    static List<ShardTask> scheduleIfAbsent(
            HistorySupport support,
            ExecutionRecord execution,
            WorkflowState state,
            List<HistoryEvent> events,
            Instant now) {
        if (state.hasOpenWorkflowTask()) {
            return List.of();
        }
        return scheduleNext(support, execution, state, events, now, 1);
    }

    static List<ShardTask> scheduleNext(
            HistorySupport support,
            ExecutionRecord execution,
            WorkflowState state,
            List<HistoryEvent> events,
            Instant now,
            int attempt) {
        return scheduleNext(support, execution, state, events, now, attempt, now);
    }

    static List<ShardTask> scheduleNext(
            HistorySupport support,
            ExecutionRecord execution,
            WorkflowState state,
            List<HistoryEvent> events,
            Instant now,
            int attempt,
            Instant eligibleAt) {
        WorkflowVersioning.Resolution versioning =
                WorkflowVersioning.resolve(
                        support.metadataStore(),
                        execution.namespaceId(),
                        execution.workflowId(),
                        execution.taskQueue(),
                        execution.buildId());
        String buildId = versioning.buildId();
        boolean versioned = versioning.versioned();
        if (versioned) {
            state.clearStickyHint();
        }
        long lastEventId =
                events.isEmpty()
                        ? Math.max(0, execution.nextEventId() - 1)
                        : HistorySupport.lastEventId(events);
        long nextEventId = lastEventId + 1;
        boolean sticky = !versioned && state.hasStickyHint();
        String stickyQueueName = sticky ? state.stickyQueueName() : null;
        long stickyTimeoutMs =
                sticky ? state.stickyTimeoutMs() : HistorySupport.DEFAULT_STICKY_TIMEOUT_MS;
        long previousStartedEventId = sticky ? state.lastStartedEventId() : 0;
        Map<String, Object> scheduledData = new LinkedHashMap<>();
        scheduledData.put(HistoryFields.TASK_QUEUE, execution.taskQueue());
        scheduledData.put(HistoryFields.ATTEMPT, attempt);
        scheduledData.put(HistoryFields.SCHEDULED_TIME, now.toString());
        scheduledData.put(HistoryFields.STICKY, sticky);
        scheduledData.put(HistoryFields.STICKY_QUEUE_NAME, stickyQueueName);
        scheduledData.put(HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS, stickyTimeoutMs);
        scheduledData.put(HistoryFields.PREVIOUS_STARTED_EVENT_ID, previousStartedEventId);
        if (buildId != null) {
            scheduledData.put(HistoryFields.BUILD_ID, buildId);
        }
        HistoryEvent scheduled =
                new HistoryEvent(
                        nextEventId,
                        now,
                        EventTypes.WORKFLOW_TASK_SCHEDULED,
                        Json.write(scheduledData));
        events.add(scheduled);
        state.apply(scheduled);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.NAMESPACE_ID, execution.namespaceId().toString());
        payload.put(HistoryFields.WORKFLOW_ID, execution.workflowId());
        payload.put(HistoryFields.RUN_ID, execution.runId().toString());
        payload.put(HistoryFields.TASK_QUEUE, execution.taskQueue());
        payload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduled.eventId());
        payload.put(HistoryFields.ATTEMPT, attempt);
        payload.put(HistoryFields.STICKY, sticky);
        payload.put(HistoryFields.STICKY_QUEUE_NAME, stickyQueueName);
        payload.put(HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS, stickyTimeoutMs);
        payload.put(HistoryFields.PREVIOUS_STARTED_EVENT_ID, previousStartedEventId);
        payload.put(HistoryFields.WORKFLOW_TASK_TIMEOUT_MS, state.workflowTaskTimeoutMs());
        if (buildId != null) {
            payload.put(HistoryFields.BUILD_ID, buildId);
        }
        ShardTask transfer =
                ShardTask.builder()
                        .shardId(execution.shardId())
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_ADD_WORKFLOW_TASK)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(eligibleAt)
                        .payloadJson(Json.write(payload))
                        .createdAt(now)
                        .dedupeKey(
                                "transfer:wf:"
                                        + execution.runId()
                                        + ":"
                                        + scheduled.eventId()
                                        + ":"
                                        + attempt)
                        .build();
        return List.of(transfer);
    }
}
