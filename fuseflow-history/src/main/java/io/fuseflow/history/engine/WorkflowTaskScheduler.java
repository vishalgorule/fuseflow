package io.fuseflow.history.engine;

import io.fuseflow.history.json.Json;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.HistoryEvent;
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
            int shardId,
            ExecutionRecord execution,
            WorkflowState state,
            List<HistoryEvent> events,
            Instant now) {
        if (state.hasOpenWorkflowTask()) {
            return List.of();
        }
        return scheduleNext(shardId, execution, state, events, now, 1);
    }

    static List<ShardTask> scheduleNext(
            int shardId,
            ExecutionRecord execution,
            WorkflowState state,
            List<HistoryEvent> events,
            Instant now,
            int attempt) {
        long nextEventId = HistorySupport.lastEventId(events) + 1;
        Map<String, Object> scheduledData = new LinkedHashMap<>();
        scheduledData.put(HistoryFields.TASK_QUEUE, execution.taskQueue());
        scheduledData.put(HistoryFields.ATTEMPT, attempt);
        scheduledData.put(HistoryFields.SCHEDULED_TIME, now.toString());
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
        ShardTask transfer =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_ADD_WORKFLOW_TASK)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(now)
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
