package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.matching.MatchingFields;
import io.fuseflow.history.model.PolledWorkflowTask;
import io.fuseflow.history.model.WorkflowCommand;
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
 * Workflow task lifecycle: poll leases a workflow task and records its start, completion applies the
 * worker commands, and failure reschedules the task.
 */
final class WorkflowTaskHandler {

    private final HistorySupport support;

    WorkflowTaskHandler(HistorySupport support) {
        this.support = support;
    }

    Optional<PolledWorkflowTask> poll(
            UUID namespaceId, String taskQueue, String identity, Duration timeout) {
        HistorySupport.requireText(taskQueue, "taskQueue");
        long deadlineNanos = HistorySupport.deadlineNanos(timeout);
        while (true) {
            Duration remaining = HistorySupport.remaining(deadlineNanos);
            Optional<MatchingTask> polled =
                    support.matching().pollWorkflowTask(namespaceId, taskQueue, remaining);
            if (polled.isEmpty()) {
                return Optional.empty();
            }
            MatchingTask task = polled.get();
            Map<String, Object> payload = Json.readMap(task.payloadJson());
            UUID runId = UUID.fromString(Json.requiredString(payload, MatchingFields.RUN_ID));
            String workflowId = Json.requiredString(payload, MatchingFields.WORKFLOW_ID);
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
            WorkflowState.OpenWorkflowTask open = state.openWorkflowTask();
            if (execution.status() != WorkflowStatus.RUNNING
                    || open == null
                    || open.scheduledEventId() != scheduledEventId
                    || open.attempt() != attempt) {
                support.matching().ack(task);
                if (System.nanoTime() >= deadlineNanos) {
                    return Optional.empty();
                }
                continue;
            }
            Instant now = support.now();
            long startedEventId;
            if (open.started()) {
                startedEventId = open.startedEventId();
            } else {
                long nextEventId = execution.nextEventId();
                Map<String, Object> data = new LinkedHashMap<>();
                data.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
                data.put(HistoryFields.IDENTITY, identity);
                data.put(HistoryFields.ATTEMPT, attempt);
                data.put(HistoryFields.STARTED_TIME, now.toString());
                HistoryEvent started =
                        new HistoryEvent(
                                nextEventId, now, EventTypes.WORKFLOW_TASK_STARTED, Json.write(data));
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
            List<HistoryEvent> history =
                    support.executionStore()
                            .getHistory(
                                    shardId,
                                    namespaceId,
                                    workflowId,
                                    runId,
                                    1,
                                    Long.MAX_VALUE,
                                    Integer.MAX_VALUE);
            TaskToken token =
                    new TaskToken(
                            TaskToken.KIND_WORKFLOW_TASK,
                            namespaceId,
                            workflowId,
                            runId,
                            scheduledEventId,
                            startedEventId,
                            attempt,
                            null,
                            task.taskId(),
                            task.queueName(),
                            task.partitionKey());
            Instant startedTime = open.startedTime() == null ? now : open.startedTime();
            return Optional.of(
                    new PolledWorkflowTask(
                            token.encode(),
                            namespaceId,
                            workflowId,
                            runId,
                            execution.workflowType(),
                            taskQueue,
                            scheduledEventId,
                            startedEventId,
                            attempt,
                            0,
                            task.createdAt(),
                            startedTime,
                            history));
        }
    }

    void respondCompleted(String taskToken, List<WorkflowCommand> commands, String identity) {
        TaskToken token = decodeWorkflowToken(taskToken);
        List<WorkflowCommand> safeCommands = commands == null ? List.of() : commands;
        WorkflowCommandProcessor.validate(safeCommands);

        TaskContext context = loadTaskContext(token);
        ExecutionRecord execution = context.execution();
        WorkflowState state = context.state();
        boolean unreadEvents = execution.nextEventId() > token.startedEventId() + 1;

        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        List<ShardTask> tasks = new ArrayList<>();

        Map<String, Object> completedData = new LinkedHashMap<>();
        completedData.put(HistoryFields.SCHEDULED_EVENT_ID, token.scheduledEventId());
        completedData.put(HistoryFields.STARTED_EVENT_ID, token.startedEventId());
        completedData.put(HistoryFields.IDENTITY, identity);
        HistoryEvent completed =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_TASK_COMPLETED,
                        Json.write(completedData));
        events.add(completed);
        state.apply(completed);

        WorkflowStatus closeStatus =
                WorkflowCommandProcessor.apply(
                        token,
                        execution,
                        state,
                        context.shardId(),
                        now,
                        events,
                        tasks,
                        safeCommands);
        if (closeStatus != null) {
            state.clear();
            tasks.add(
                    HistorySupport.visibilityCloseTask(
                            execution, now, HistorySupport.lastEventId(events)));
        } else if (unreadEvents) {
            tasks.addAll(
                    WorkflowTaskScheduler.scheduleIfAbsent(
                            context.shardId(), execution, state, events, now));
        }

        tasks.add(HistorySupport.replicationTask(execution, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        ExecutionUpdateRequest update =
                support.updateBuilder(context.shardId(), context.rangeId(), execution)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .closeStatus(closeStatus)
                        .closeTime(closeStatus == null ? null : now)
                        .build();
        support.apply(update);
        support.ackMatchingTask(token, MatchingTaskKind.WORKFLOW);
    }

    void respondFailed(String taskToken, String cause, Object failure, String identity) {
        TaskToken token = decodeWorkflowToken(taskToken);
        TaskContext context = loadTaskContext(token);
        ExecutionRecord execution = context.execution();
        WorkflowState state = context.state();
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();

        Map<String, Object> failedData = new LinkedHashMap<>();
        failedData.put(HistoryFields.SCHEDULED_EVENT_ID, token.scheduledEventId());
        failedData.put(HistoryFields.STARTED_EVENT_ID, token.startedEventId());
        failedData.put(
                HistoryFields.CAUSE, cause == null ? "UNHANDLED_FAILURE" : cause);
        failedData.put(HistoryFields.FAILURE, failure);
        failedData.put(HistoryFields.IDENTITY, identity);
        HistoryEvent failed =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_TASK_FAILED,
                        Json.write(failedData));
        events.add(failed);
        state.apply(failed);

        int nextAttempt = token.attempt() + 1;
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleNext(
                                context.shardId(), execution, state, events, now, nextAttempt));
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        ExecutionUpdateRequest update =
                support.updateBuilder(context.shardId(), context.rangeId(), execution)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build();
        support.apply(update);
        support.ackMatchingTask(token, MatchingTaskKind.WORKFLOW);
    }

    private TaskContext loadTaskContext(TaskToken token) {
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
        WorkflowState.OpenWorkflowTask open = state.openWorkflowTask();
        if (open == null
                || open.scheduledEventId() != token.scheduledEventId()
                || open.attempt() != token.attempt()
                || !open.started()
                || open.startedEventId() != token.startedEventId()) {
            throw new HistoryException(Code.FAILED_PRECONDITION, "Stale workflow task token");
        }
        return new TaskContext(shardId, rangeId, execution, state);
    }

    private static TaskToken decodeWorkflowToken(String taskToken) {
        TaskToken token = TaskToken.decode(taskToken);
        if (!TaskToken.KIND_WORKFLOW_TASK.equals(token.kind())) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Token is not a workflow task token");
        }
        return token;
    }

    private record TaskContext(
            int shardId, long rangeId, ExecutionRecord execution, WorkflowState state) {
    }
}
