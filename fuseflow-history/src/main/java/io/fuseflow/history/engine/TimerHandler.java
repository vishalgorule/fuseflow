package io.fuseflow.history.engine;

import io.fuseflow.history.json.Json;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Handles durable workflow timers and the run timeout timer.
 */
final class TimerHandler {

    private final HistorySupport support;

    TimerHandler(HistorySupport support) {
        this.support = support;
    }

    void handleTimerFire(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        String timerId = Json.string(payload, HistoryFields.TIMER_ID);
        long startedEventId = Json.longValue(payload, HistoryFields.STARTED_EVENT_ID, 0);
        int shardId = support.shardIdFor(task.namespaceId(), task.workflowId());
        long rangeId = support.ensureOwned(shardId);
        LoadedExecution loaded =
                support.load(shardId, task.namespaceId(), task.workflowId(), task.runId());
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        WorkflowState.PendingTimer timer = timerId == null ? null : state.findTimer(timerId);
        if (timer == null || timer.startedEventId() != startedEventId) {
            return;
        }
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.TIMER_ID, timerId);
        data.put(HistoryFields.STARTED_EVENT_ID, startedEventId);
        data.put(HistoryFields.IDENTITY, "history");
        HistoryEvent fired =
                new HistoryEvent(
                        execution.nextEventId(), now, EventTypes.TIMER_FIRED, Json.write(data));
        events.add(fired);
        state.apply(fired);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                shardId, execution, state, events, now));
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        ExecutionUpdateRequest update =
                support.updateBuilder(shardId, rangeId, execution)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build();
        support.apply(update);
    }

    void handleRunTimeout(ShardTask task) {
        int shardId = support.shardIdFor(task.namespaceId(), task.workflowId());
        long rangeId = support.ensureOwned(shardId);
        LoadedExecution loaded =
                support.load(shardId, task.namespaceId(), task.workflowId(), task.runId());
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.TIMEOUT_TYPE, EventTypes.TIMEOUT_START_TO_CLOSE);
        data.put(HistoryFields.CAUSE, "RUN_TIMEOUT");
        HistoryEvent timedOut =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_EXECUTION_TIMED_OUT,
                        Json.write(data));
        events.add(timedOut);
        long lastEventId = timedOut.eventId();
        List<ShardTask> tasks =
                new ArrayList<>(
                        ClosingTasks.forClose(
                                execution,
                                state,
                                now,
                                EventTypes.PARENT_EVENT_TIMED_OUT,
                                null,
                                Map.of(
                                        HistoryFields.TIMEOUT_TYPE,
                                        EventTypes.TIMEOUT_START_TO_CLOSE),
                                null,
                                lastEventId,
                                true,
                                support.retentionMillis(execution)));
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        state.clear();
        ExecutionUpdateRequest update =
                support.updateBuilder(shardId, rangeId, execution)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .closeStatus(WorkflowStatus.TIMED_OUT)
                        .closeTime(now)
                        .retentionDays(support.retentionDaysFor(execution))
                        .build();
        support.apply(update);
    }
}
