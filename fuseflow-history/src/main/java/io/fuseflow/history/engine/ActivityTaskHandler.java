package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.matching.MatchingFields;
import io.fuseflow.history.model.PolledActivityTask;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Activity task lifecycle: poll leases an activity task and records its start, completion and
 * failure append the result event and schedule the next workflow task when needed.
 */
final class ActivityTaskHandler {

    private final HistorySupport support;

    ActivityTaskHandler(HistorySupport support) {
        this.support = support;
    }

    Optional<PolledActivityTask> poll(
            UUID namespaceId, String taskQueue, String identity, Duration timeout) {
        HistorySupport.requireText(taskQueue, "taskQueue");
        long deadlineNanos = HistorySupport.deadlineNanos(timeout);
        while (true) {
            Duration remaining = HistorySupport.remaining(deadlineNanos);
            Optional<MatchingTask> polled =
                    support.matching().pollActivityTask(namespaceId, taskQueue, remaining);
            if (polled.isEmpty()) {
                return Optional.empty();
            }
            MatchingTask task = polled.get();
            Map<String, Object> payload = Json.readMap(task.payloadJson());
            UUID runId = UUID.fromString(Json.requiredString(payload, MatchingFields.RUN_ID));
            String workflowId = Json.requiredString(payload, MatchingFields.WORKFLOW_ID);
            String activityId = Json.requiredString(payload, MatchingFields.ACTIVITY_ID);
            String activityType = Json.requiredString(payload, MatchingFields.ACTIVITY_TYPE);
            String workflowType = Json.string(payload, MatchingFields.WORKFLOW_TYPE);
            long scheduledEventId =
                    Json.longValue(payload, MatchingFields.SCHEDULED_EVENT_ID, 0);
            int attempt = Json.intValue(payload, MatchingFields.ATTEMPT, 1);
            int shardId = support.shardIdFor(namespaceId, workflowId);
            long rangeId = support.ensureOwned(shardId);
            LoadedExecution loaded;
            try {
                loaded = support.load(shardId, namespaceId, workflowId, runId);
            } catch (HistoryException e) {
                support.matching().ack(task);
                continue;
            }
            ExecutionRecord execution = loaded.execution();
            WorkflowState state = loaded.state();
            WorkflowState.PendingActivity pending = state.findByScheduledEventId(scheduledEventId);
            if (execution.status() != WorkflowStatus.RUNNING
                    || pending == null
                    || !activityId.equals(pending.activityId())
                    || (pending.attempt() != 0 && pending.attempt() != attempt)) {
                support.matching().ack(task);
                if (System.nanoTime() >= deadlineNanos) {
                    return Optional.empty();
                }
                continue;
            }
            Instant now = support.now();
            long startedEventId;
            if (pending.started()) {
                startedEventId = pending.startedEventId();
            } else {
                long nextEventId = execution.nextEventId();
                Map<String, Object> data = new LinkedHashMap<>();
                data.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
                data.put(HistoryFields.ACTIVITY_ID, activityId);
                data.put(HistoryFields.IDENTITY, identity);
                data.put(HistoryFields.ATTEMPT, attempt);
                data.put(HistoryFields.STARTED_TIME, now.toString());
                HistoryEvent started =
                        new HistoryEvent(
                                nextEventId, now, EventTypes.ACTIVITY_TASK_STARTED, Json.write(data));
                state.apply(started);
                ExecutionUpdateRequest update =
                        support.updateBuilder(shardId, rangeId, execution)
                                .events(List.of(started))
                                .tasks(
                                        List.of(
                                                HistorySupport.replicationTask(
                                                        execution, List.of(started), now)))
                                .snapshot(new ExecutionSnapshot(nextEventId, state.toSnapshotJson(), now))
                                .build();
                support.apply(update);
                startedEventId = nextEventId;
            }
            TaskToken token =
                    new TaskToken(
                            TaskToken.KIND_ACTIVITY_TASK,
                            namespaceId,
                            workflowId,
                            runId,
                            scheduledEventId,
                            startedEventId,
                            attempt,
                            activityId,
                            task.taskId(),
                            task.queueName(),
                            task.partitionKey());
            return Optional.of(
                    new PolledActivityTask(
                            token.encode(),
                            namespaceId,
                            workflowId,
                            runId,
                            workflowType,
                            activityId,
                            activityType,
                            Json.string(payload, MatchingFields.TASK_QUEUE),
                            payload.get(MatchingFields.INPUT),
                            attempt,
                            scheduledEventId,
                            startedEventId,
                            Json.longValue(
                                    payload,
                                    MatchingFields.START_TO_CLOSE_TIMEOUT_MS,
                                    HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS),
                            Json.longValue(payload, MatchingFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, 0),
                            Json.longValue(payload, MatchingFields.HEARTBEAT_TIMEOUT_MS, 0),
                            Json.string(payload, MatchingFields.RETRY_POLICY_JSON)));
        }
    }

    void respondCompleted(String taskToken, Object result) {
        ActivityResponseContext context = prepareResponse(taskToken);
        Instant now = support.now();
        TaskToken token = context.token();
        ExecutionRecord execution = context.execution();
        WorkflowState state = context.state();

        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SCHEDULED_EVENT_ID, token.scheduledEventId());
        data.put(HistoryFields.STARTED_EVENT_ID, token.startedEventId());
        data.put(HistoryFields.ACTIVITY_ID, token.activityId());
        data.put(HistoryFields.RESULT, result);
        HistoryEvent completed =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.ACTIVITY_TASK_COMPLETED,
                        Json.write(data));
        List<HistoryEvent> events = new ArrayList<>();
        events.add(completed);
        state.apply(completed);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                context.shardId(), execution, state, events, now));
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        commitTransition(context, events, tasks, state, HistorySupport.lastEventId(events), now);
        support.ackMatchingTask(token, MatchingTaskKind.ACTIVITY);
    }

    void respondFailed(String taskToken, Object failure, String identity) {
        ActivityResponseContext context = prepareResponse(taskToken);
        Instant now = support.now();
        TaskToken token = context.token();
        ExecutionRecord execution = context.execution();
        WorkflowState state = context.state();

        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SCHEDULED_EVENT_ID, token.scheduledEventId());
        data.put(HistoryFields.STARTED_EVENT_ID, token.startedEventId());
        data.put(HistoryFields.ACTIVITY_ID, token.activityId());
        data.put(HistoryFields.FAILURE, failure);
        data.put(HistoryFields.IDENTITY, identity);
        data.put(HistoryFields.RETRY_STATE, "RETRY_EXHAUSTED");
        HistoryEvent failed =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.ACTIVITY_TASK_FAILED,
                        Json.write(data));
        List<HistoryEvent> events = new ArrayList<>();
        events.add(failed);
        state.apply(failed);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                context.shardId(), execution, state, events, now));
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        commitTransition(context, events, tasks, state, HistorySupport.lastEventId(events), now);
        support.ackMatchingTask(token, MatchingTaskKind.ACTIVITY);
    }

    private ActivityResponseContext prepareResponse(String taskToken) {
        TaskToken token = TaskToken.decode(taskToken);
        if (!TaskToken.KIND_ACTIVITY_TASK.equals(token.kind())) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Token is not an activity task token");
        }
        int shardId = support.shardIdFor(token.namespaceId(), token.workflowId());
        long rangeId = support.ensureOwned(shardId);
        LoadedExecution loaded =
                support.load(shardId, token.namespaceId(), token.workflowId(), token.runId());
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Workflow is closed: " + execution.status());
        }
        WorkflowState state = loaded.state();
        WorkflowState.PendingActivity pending = state.findByScheduledEventId(token.scheduledEventId());
        if (pending == null
                || !token.activityId().equals(pending.activityId())
                || pending.attempt() != token.attempt()
                || !pending.started()
                || pending.startedEventId() != token.startedEventId()) {
            throw new HistoryException(Code.FAILED_PRECONDITION, "Stale activity task token");
        }
        return new ActivityResponseContext(token, shardId, rangeId, execution, state);
    }

    private void commitTransition(
            ActivityResponseContext context,
            List<HistoryEvent> events,
            List<ShardTask> tasks,
            WorkflowState state,
            long lastEventId,
            Instant now) {
        ExecutionUpdateRequest update =
                support.updateBuilder(context.shardId(), context.rangeId(), context.execution())
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build();
        support.apply(update);
    }

    private record ActivityResponseContext(
            TaskToken token,
            int shardId,
            long rangeId,
            ExecutionRecord execution,
            WorkflowState state) {
    }
}
