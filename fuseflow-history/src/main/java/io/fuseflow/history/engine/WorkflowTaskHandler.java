package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.matching.MatchingFields;
import io.fuseflow.history.visibility.SearchAttributes;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.ContinuedRun;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.contracts.model.WorkflowStatus;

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
 * worker commands, failure reschedules the task, and timers handle sticky schedule-to-start and
 * start-to-close timeouts.
 */
final class WorkflowTaskHandler {

    static final long MAX_HISTORY_PAGE_BYTES = 1_000_000;
    static final int MAX_HISTORY_PAGE_EVENTS = 1_000;

    private final HistorySupport support;
    private final UpdateCoordinator updates;
    private final WorkflowQueryHandler workflowQueries;

    WorkflowTaskHandler(HistorySupport support) {
        this(support, new UpdateCoordinator(), null);
    }

    WorkflowTaskHandler(HistorySupport support, UpdateCoordinator updates) {
        this(support, updates, null);
    }

    WorkflowTaskHandler(
            HistorySupport support, UpdateCoordinator updates, WorkflowQueryHandler workflowQueries) {
        this.support = support;
        this.updates = updates;
        this.workflowQueries = workflowQueries;
    }

    Optional<PolledWorkflowTask> poll(
            UUID namespaceId, String taskQueue, String identity, Duration timeout) {
        return poll(
                new PollWorkflowTaskRequest(
                        namespaceId, taskQueue, null, identity, null, null, false, timeout));
    }

    Optional<PolledWorkflowTask> poll(PollWorkflowTaskRequest request) {
        HistorySupport.requireText(request.taskQueue(), "taskQueue");
        HistorySupport.requireText(request.identity(), "identity");
        long deadlineNanos = HistorySupport.deadlineNanos(request.timeout());
        while (true) {
            Duration remaining = HistorySupport.remaining(deadlineNanos);
            PollWorkflowTaskRequest pollRequest =
                    new PollWorkflowTaskRequest(
                            request.namespaceId(),
                            request.taskQueue(),
                            request.partition(),
                            request.identity(),
                            request.buildId(),
                            request.stickyAttributes(),
                            request.queryOnly(),
                            remaining);
            Optional<MatchingTask> polled = support.matching().pollWorkflowTask(pollRequest);
            if (polled.isEmpty()) {
                return Optional.empty();
            }
            Optional<PolledWorkflowTask> handled =
                    handlePolledWorkflowTask(polled.get(), request, deadlineNanos);
            if (handled.isPresent()) {
                return handled;
            }
            if (System.nanoTime() >= deadlineNanos) {
                return Optional.empty();
            }
        }
    }

    Optional<PolledWorkflowTask> handlePolled(
            MatchingTask task, PollWorkflowTaskRequest request) {
        long deadlineNanos = HistorySupport.deadlineNanos(request.timeout());
        return handlePolledWorkflowTask(task, request, deadlineNanos);
    }

    private Optional<PolledWorkflowTask> handlePolledWorkflowTask(
            MatchingTask task, PollWorkflowTaskRequest request, long deadlineNanos) {
        if (task.kind() == MatchingTaskKind.QUERY) {
            Map<String, Object> queryPayload = Json.readMap(task.payloadJson());
            String queryWorkflowId =
                    Json.requiredString(queryPayload, MatchingFields.WORKFLOW_ID);
            int queryShardId = support.shardIdFor(request.namespaceId(), queryWorkflowId);
            if (support.remoteOwnerId(queryShardId) != null) {
                throw new PollForwardException(queryShardId, task, request);
            }
            Optional<PolledWorkflowTask> queryTask = handleQueryPoll(task);
            if (queryTask.isPresent()) {
                String queryId = queryTask.get().query().queryId();
                if (workflowQueries == null
                        || workflowQueries.attachMatchingTask(queryId, task)) {
                    return queryTask;
                }
            }
            support.matching().ack(task);
            return Optional.empty();
        }
            while (true) {
                try {
                    Map<String, Object> payload = Json.readMap(task.payloadJson());
                    UUID runId = UUID.fromString(Json.requiredString(payload, MatchingFields.RUN_ID));
                    String workflowId = Json.requiredString(payload, MatchingFields.WORKFLOW_ID);
                    long scheduledEventId =
                            Json.longValue(payload, MatchingFields.SCHEDULED_EVENT_ID, 0);
                    int attempt = Json.intValue(payload, MatchingFields.ATTEMPT, 1);
                    int shardId = support.shardIdFor(request.namespaceId(), workflowId);
                    if (support.remoteOwnerId(shardId) != null) {
                        throw new PollForwardException(shardId, task, request);
                    }
                    long rangeId = support.ensureOwned(shardId);
                    LoadedExecution loaded;
                    try {
                        loaded = support.load(shardId, request.namespaceId(), workflowId, runId);
                    } catch (HistoryException e) {
                        support.matching().ack(task);
                        break;
                    }
                    ExecutionRecord execution = loaded.execution();
                    WorkflowState state = loaded.state();
                    WorkflowState.OpenWorkflowTask open = state.openWorkflowTask();
                    if (execution.status() != WorkflowStatus.RUNNING
                            || open == null
                            || open.scheduledEventId() != scheduledEventId
                            || open.attempt() != attempt) {
                        support.matching().ack(task);
                        break;
                    }
                    String taskBuildId = Json.string(payload, MatchingFields.BUILD_ID);
                    if (taskBuildId != null
                            && !taskBuildId.isBlank()
                            && (request.buildId() == null
                                    || !taskBuildId.equals(request.buildId()))) {
                        support.matching().ack(task);
                        break;
                    }
                    Instant now = support.now();
                    long startedEventId;
                    if (open.started()) {
                        startedEventId = open.startedEventId();
                    } else {
                        long nextEventId = execution.nextEventId();
                        Map<String, Object> data = new LinkedHashMap<>();
                        data.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
                        data.put(HistoryFields.IDENTITY, request.identity());
                        data.put(HistoryFields.ATTEMPT, attempt);
                        data.put(HistoryFields.STARTED_TIME, now.toString());
                        data.put(HistoryFields.MATCHING_TASK_ID, task.taskId().toString());
                        data.put(HistoryFields.QUEUE_NAME, task.queueName());
                        data.put(HistoryFields.PARTITION_KEY, task.partitionKey());
                        if (request.buildId() != null) {
                            data.put(HistoryFields.BUILD_ID, request.buildId());
                        }
                        HistoryEvent started =
                                new HistoryEvent(
                                        nextEventId, now, EventTypes.WORKFLOW_TASK_STARTED, Json.write(data));
                        state.apply(started);
                        List<ShardTask> tasks = new ArrayList<>();
                        tasks.add(
                                HistorySupport.replicationTask(
                                        execution, List.of(started), now));
                        long timeoutMs = state.workflowTaskTimeoutMs();
                        if (timeoutMs <= 0) {
                            timeoutMs = HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS;
                        }
                        Map<String, Object> timerPayload = new LinkedHashMap<>();
                        timerPayload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
                        timerPayload.put(HistoryFields.STARTED_EVENT_ID, nextEventId);
                        timerPayload.put(HistoryFields.ATTEMPT, attempt);
                        timerPayload.put(HistoryFields.TIMEOUT_TYPE, EventTypes.TIMEOUT_START_TO_CLOSE);
                        tasks.add(
                                HistorySupport.timerTask(
                                        execution,
                                        EventTypes.SHARD_TASK_WORKFLOW_TASK_TIMEOUT,
                                        now.plusMillis(timeoutMs),
                                        now,
                                        "timer:wf:s2c:"
                                                + runId
                                                + ":"
                                                + scheduledEventId
                                                + ":"
                                                + attempt,
                                        timerPayload));
                        ExecutionUpdateRequest update =
                                support.updateBuilder(shardId, rangeId, execution)
                                        .events(List.of(started))
                                        .tasks(tasks)
                                        .snapshot(new ExecutionSnapshot(nextEventId, state.toSnapshotJson(), now))
                                        .build();
                        support.apply(update);
                        startedEventId = nextEventId;
                    }
                    long totalEvents = Math.max(startedEventId, execution.nextEventId() - 1);
                    boolean sticky = open.sticky() || isStickyPartition(task.partitionKey());
                    long previousStartedEventId = sticky ? open.previousStartedEventId() : 0;
                    long fromEventId = sticky && previousStartedEventId > 0 ? previousStartedEventId + 1 : 1;
                    List<HistoryEvent> history =
                            support.executionStore()
                                    .getHistory(
                                            shardId,
                                            request.namespaceId(),
                                            workflowId,
                                            runId,
                                            fromEventId,
                                            Long.MAX_VALUE,
                                            (int) MAX_HISTORY_PAGE_BYTES);
                    if (history.size() > MAX_HISTORY_PAGE_EVENTS) {
                        history = new ArrayList<>(history.subList(0, MAX_HISTORY_PAGE_EVENTS));
                    }
                    String nextPageToken = null;
                    if (!history.isEmpty()) {
                        long lastFetchedId = history.get(history.size() - 1).eventId();
                        if (lastFetchedId < totalEvents) {
                            nextPageToken = String.valueOf(lastFetchedId + 1);
                        }
                    }
                    String stickyQueueName =
                            open.stickyQueueName() != null
                                    ? open.stickyQueueName()
                                    : Json.string(payload, MatchingFields.STICKY_QUEUE_NAME);
                    TaskToken token =
                            new TaskToken(
                                    TaskToken.KIND_WORKFLOW_TASK,
                                    request.namespaceId(),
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
                    List<PolledWorkflowTask.PendingUpdate> pendingUpdates = new ArrayList<>();
                    for (WorkflowState.UpdateRecord update : state.pendingUpdateRequests()) {
                        pendingUpdates.add(
                                new PolledWorkflowTask.PendingUpdate(
                                        update.updateId(),
                                        update.name(),
                                        update.input(),
                                        update.requestId()));
                    }
                    return Optional.of(
                            new PolledWorkflowTask(
                                    token.encode(),
                                    request.namespaceId(),
                                    workflowId,
                                    runId,
                                    execution.workflowType(),
                                    execution.taskQueue(),
                                    scheduledEventId,
                                    startedEventId,
                                    attempt,
                                    previousStartedEventId,
                                    task.createdAt(),
                                    startedTime,
                                    history,
                                    sticky,
                                    stickyQueueName,
                                    totalEvents,
                                    nextPageToken,
                                    pendingUpdates,
                                    state.cancelRequested(),
                                    null,
                                    taskBuildId != null ? taskBuildId : execution.buildId()));
                } catch (HistoryException e) {
                    String failedWorkflowId =
                            Json.string(
                                    Json.readMap(task.payloadJson()), MatchingFields.WORKFLOW_ID);
                    if (failedWorkflowId != null) {
                        int failedShardId =
                                support.shardIdFor(request.namespaceId(), failedWorkflowId);
                        if (support.remoteOwnerId(failedShardId) != null) {
                            throw new PollForwardException(failedShardId, task, request);
                        }
                    }
                    if ((e.code() == Code.UNAVAILABLE || e.code() == Code.OWNER_MISMATCH)
                            && System.nanoTime() < deadlineNanos) {
                        try {
                            Thread.sleep(5);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            return Optional.empty();
                        }
                        continue;
                    }
                    throw e;
                }
            }

        return Optional.empty();
    }

    private Optional<PolledWorkflowTask> handleQueryPoll(MatchingTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        UUID namespaceId =
                UUID.fromString(Json.requiredString(payload, MatchingFields.NAMESPACE_ID));
        String workflowId = Json.requiredString(payload, MatchingFields.WORKFLOW_ID);
        UUID runId = UUID.fromString(Json.requiredString(payload, MatchingFields.RUN_ID));
        String queryId = Json.requiredString(payload, MatchingFields.QUERY_ID);
        String queryType = Json.requiredString(payload, MatchingFields.QUERY_TYPE);
        boolean strong = Json.boolValue(payload, MatchingFields.STRONG, true);
        int shardId = support.shardIdFor(namespaceId, workflowId);
        support.ensureOwned(shardId);
        LoadedExecution loaded;
        try {
            loaded = support.load(shardId, namespaceId, workflowId, runId);
        } catch (HistoryException e) {
            if (e.code() == Code.NOT_FOUND) {
                return Optional.empty();
            }
            throw e;
        }
        ExecutionRecord execution = loaded.execution();
        List<HistoryEvent> history =
                support.executionStore()
                        .getHistory(
                                shardId,
                                namespaceId,
                                workflowId,
                                runId,
                                1,
                                Long.MAX_VALUE,
                                10_000_000);
        PolledWorkflowTask.QueryTask query =
                new PolledWorkflowTask.QueryTask(
                        queryId,
                        queryType,
                        payload.get(MatchingFields.QUERY_ARGS),
                        strong,
                        task.taskId(),
                        task.queueName(),
                        task.partitionKey(),
                        task.createdAt());
        return Optional.of(
                new PolledWorkflowTask(
                        "",
                        namespaceId,
                        workflowId,
                        runId,
                        execution.workflowType(),
                        execution.taskQueue(),
                        0,
                        0,
                        0,
                        0,
                        task.createdAt(),
                        null,
                        history,
                        false,
                        null,
                        strong ? history.size() : 0,
                        null,
                        List.of(),
                        false,
                        query,
                        execution.buildId()));
    }

    WorkflowHistory historyForTask(String taskToken, String nextPageToken) {
        TaskToken token = decodeWorkflowToken(taskToken);
        TaskContext context = loadTaskContext(token);
        int shardId = context.shardId();
        ExecutionRecord execution = context.execution();
        long from = 1;
        if (nextPageToken != null && !nextPageToken.isBlank()) {
            try {
                from = Long.parseLong(nextPageToken);
            } catch (NumberFormatException e) {
                throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid history page token");
            }
        }
        long totalEvents = Math.max(0, execution.nextEventId() - 1);
        if (from > totalEvents) {
            return new WorkflowHistory(List.of(), null);
        }
        List<HistoryEvent> history =
                support.executionStore()
                        .getHistory(
                                shardId,
                                token.namespaceId(),
                                token.workflowId(),
                                token.runId(),
                                from,
                                Long.MAX_VALUE,
                                (int) MAX_HISTORY_PAGE_BYTES);
        if (history.size() > MAX_HISTORY_PAGE_EVENTS) {
            history = new ArrayList<>(history.subList(0, MAX_HISTORY_PAGE_EVENTS));
        }
        String next = null;
        if (!history.isEmpty()) {
            long last = history.get(history.size() - 1).eventId();
            if (last < totalEvents) {
                next = String.valueOf(last + 1);
            }
        }
        return new WorkflowHistory(history, next);
    }

    void respondCompleted(String taskToken, List<WorkflowCommand> commands, String identity) {
        respondCompleted(taskToken, commands, identity, null);
    }

    void respondCompleted(
            String taskToken,
            List<WorkflowCommand> commands,
            String identity,
            StickyAttributes stickyAttributes) {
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

        WorkflowCommandProcessor.ApplyResult applyResult =
                WorkflowCommandProcessor.apply(
                        support,
                        token,
                        execution,
                        state,
                        context.shardId(),
                        now,
                        events,
                        tasks,
                        safeCommands);
        WorkflowStatus closeStatus = applyResult.closeStatus();
        ContinuedRun continuedRun = null;
        if (closeStatus != null) {
            long lastEventId = HistorySupport.lastEventId(events);
            if (closeStatus == WorkflowStatus.CONTINUED_AS_NEW
                    && applyResult.continueAsNew() != null) {
                continuedRun =
                        buildContinuedRun(
                                context.shardId(),
                                execution,
                                state,
                                applyResult.continueAsNew(),
                                now);
                tasks.addAll(
                        ClosingTasks.forClose(
                                execution,
                                state,
                                now,
                                null,
                                null,
                                null,
                                null,
                                lastEventId,
                                false,
                                support.retentionMillis(execution)));
            } else {
                Map<String, Object> closeData =
                        Json.readMap(events.get(events.size() - 1).dataJson());
                Object result =
                        closeStatus == WorkflowStatus.COMPLETED
                                ? closeData.get(HistoryFields.RESULT)
                                : null;
                Object failure =
                        closeStatus == WorkflowStatus.FAILED
                                ? closeData.get(HistoryFields.FAILURE)
                                : null;
                Object details =
                        closeStatus == WorkflowStatus.CANCELED
                                ? closeData.get(HistoryFields.DETAILS)
                                : null;
                tasks.addAll(
                        ClosingTasks.forClose(
                                execution,
                                state,
                                now,
                                ClosingTasks.statusFor(closeStatus),
                                result,
                                failure,
                                details,
                                lastEventId,
                                true,
                                support.retentionMillis(execution)));
            }
            state.clear();
        } else {
            if (stickyAttributes != null) {
                state.setStickyHint(
                        stickyAttributes.taskQueue(), stickyAttributes.scheduleToStartTimeoutMs());
            } else {
                state.clearStickyHint();
            }
            if (unreadEvents || !state.pendingUpdateRequests().isEmpty()) {
                tasks.addAll(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                support, execution, state, events, now));
            }
        }

        tasks.add(HistorySupport.replicationTask(execution, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        ExecutionUpdateRequest.Builder updateBuilder =
                support.updateBuilder(context.shardId(), context.rangeId(), execution)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .closeStatus(closeStatus)
                        .closeTime(closeStatus == null ? null : now);
        if (applyResult.searchAttributesJson() != null) {
            updateBuilder.searchAttributesJson(applyResult.searchAttributesJson());
        }
        if (continuedRun != null) {
            updateBuilder.continuedRun(continuedRun);
        }
        if (closeStatus != null) {
            updateBuilder.retentionDays(support.retentionDaysFor(execution));
        }
        support.apply(updateBuilder.build());
        updates.completeOutcomes(execution.runId(), applyResult.updateOutcomes());
        support.ackMatchingTask(token, MatchingTaskKind.WORKFLOW);
    }

    void respondFailed(String taskToken, String cause, Object failure, String identity) {
        TaskToken token = decodeWorkflowToken(taskToken);
        TaskContext context = loadTaskContext(token);
        ExecutionRecord execution = context.execution();
        WorkflowState state = context.state();
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();

        String effectiveCause = cause == null ? "UNHANDLED_FAILURE" : cause;
        Map<String, Object> failedData = new LinkedHashMap<>();
        failedData.put(HistoryFields.SCHEDULED_EVENT_ID, token.scheduledEventId());
        failedData.put(HistoryFields.STARTED_EVENT_ID, token.startedEventId());
        failedData.put(HistoryFields.CAUSE, effectiveCause);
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
        state.clearStickyHint();

        int nextAttempt = token.attempt() + 1;
        Instant eligibleAt;
        if ("STICKY_STATE_MISSING".equals(effectiveCause)) {
            eligibleAt = now;
        } else {
            eligibleAt = now.plusMillis(HistorySupport.workflowTaskRetryDelayMs(token.attempt()));
        }
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleNext(
                                support,
                                execution,
                                state,
                                events,
                                now,
                                nextAttempt,
                                eligibleAt));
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

    /** Handles the sticky schedule-to-start timeout timer. */
    void handleStickyTimeoutTimer(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        long scheduledEventId = Json.longValue(payload, HistoryFields.SCHEDULED_EVENT_ID, 0);
        int attempt = Json.intValue(payload, HistoryFields.ATTEMPT, 1);
        int shardId = support.shardIdFor(task.namespaceId(), task.workflowId());
        long rangeId = support.ensureOwned(shardId);
        LoadedExecution loaded =
                support.load(shardId, task.namespaceId(), task.workflowId(), task.runId());
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        WorkflowState.OpenWorkflowTask open = state.openWorkflowTask();
        if (open == null
                || open.started()
                || !open.sticky()
                || open.scheduledEventId() != scheduledEventId
                || open.attempt() != attempt) {
            return;
        }
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> timedOutData = new LinkedHashMap<>();
        timedOutData.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        timedOutData.put(HistoryFields.ATTEMPT, attempt);
        timedOutData.put(HistoryFields.TIMEOUT_TYPE, EventTypes.TIMEOUT_SCHEDULE_TO_START);
        HistoryEvent timedOut =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_TASK_TIMED_OUT,
                        Json.write(timedOutData));
        events.add(timedOut);
        state.apply(timedOut);

        String stickyQueue = open.stickyQueueName();
        if (stickyQueue != null && !stickyQueue.isBlank()) {
            support.ackMatchingTask(
                    task.namespaceId(),
                    task.workflowId(),
                    HistorySupport.workflowTaskId(task.runId(), scheduledEventId, attempt),
                    execution.taskQueue(),
                    "sticky:" + stickyQueue,
                    MatchingTaskKind.WORKFLOW);
        }
        state.clearStickyHint();
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleNext(
                                support,
                                execution,
                                state,
                                events,
                                now,
                                attempt + 1,
                                now));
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

    /** Handles the workflow task start-to-close timeout timer. */
    void handleStartToCloseTimeoutTimer(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        long scheduledEventId = Json.longValue(payload, HistoryFields.SCHEDULED_EVENT_ID, 0);
        long startedEventId = Json.longValue(payload, HistoryFields.STARTED_EVENT_ID, 0);
        int attempt = Json.intValue(payload, HistoryFields.ATTEMPT, 1);
        int shardId = support.shardIdFor(task.namespaceId(), task.workflowId());
        long rangeId = support.ensureOwned(shardId);
        LoadedExecution loaded =
                support.load(shardId, task.namespaceId(), task.workflowId(), task.runId());
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        WorkflowState.OpenWorkflowTask open = state.openWorkflowTask();
        if (open == null
                || !open.started()
                || open.scheduledEventId() != scheduledEventId
                || open.attempt() != attempt
                || open.startedEventId() != startedEventId) {
            return;
        }
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> timedOutData = new LinkedHashMap<>();
        timedOutData.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        timedOutData.put(HistoryFields.STARTED_EVENT_ID, startedEventId);
        timedOutData.put(HistoryFields.ATTEMPT, attempt);
        timedOutData.put(HistoryFields.TIMEOUT_TYPE, EventTypes.TIMEOUT_START_TO_CLOSE);
        HistoryEvent timedOut =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_TASK_TIMED_OUT,
                        Json.write(timedOutData));
        events.add(timedOut);
        state.apply(timedOut);

        support.ackMatchingTask(
                task.namespaceId(),
                task.workflowId(),
                open.matchingTaskId(),
                open.queueName(),
                open.partitionKey(),
                MatchingTaskKind.WORKFLOW);
        state.clearStickyHint();
        Instant eligibleAt =
                now.plusMillis(HistorySupport.workflowTaskRetryDelayMs(attempt));
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleNext(
                                support,
                                execution,
                                state,
                                events,
                                now,
                                attempt + 1,
                                eligibleAt));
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

    private ContinuedRun buildContinuedRun(
            int shardId,
            ExecutionRecord execution,
            WorkflowState state,
            Map<String, Object> attrs,
            Instant now) {
        UUID newRunId = UUID.fromString(Json.requiredString(attrs, HistoryFields.NEW_RUN_ID));
        String workflowType = Json.string(attrs, HistoryFields.WORKFLOW_TYPE);
        if (workflowType == null || workflowType.isBlank()) {
            workflowType = execution.workflowType();
        }
        String taskQueue = Json.string(attrs, HistoryFields.TASK_QUEUE);
        if (taskQueue == null || taskQueue.isBlank()) {
            taskQueue = execution.taskQueue();
        }
        Map<String, Object> memo = asMap(attrs.get(HistoryFields.MEMO));
        Map<String, Object> searchAttrs = asMap(attrs.get(HistoryFields.SEARCH_ATTRIBUTES));
        if (!searchAttrs.isEmpty()) {
            SearchAttributes.validateAndConvert(
                    searchAttrs, support.metadataStore().listSearchAttributes());
        }
        StartWorkflowRequest next =
                StartWorkflowRequest.builder()
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .workflowType(workflowType)
                        .taskQueue(taskQueue)
                        .input(attrs.get(HistoryFields.INPUT))
                        .workflowExecutionTimeoutMs(
                                Json.longValue(attrs, HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS, 0))
                        .workflowRunTimeoutMs(
                                Json.longValue(attrs, HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, 0))
                        .workflowTaskTimeoutMs(
                                Json.longValue(
                                        attrs,
                                        HistoryFields.WORKFLOW_TASK_TIMEOUT_MS,
                                        state.workflowTaskTimeoutMs()))
                        .memo(memo)
                        .searchAttributes(searchAttrs)
                        .identity(Json.string(attrs, HistoryFields.IDENTITY))
                        .buildId(execution.buildId())
                        .parentWorkflowId(state.parentWorkflowId())
                        .parentRunId(state.parentRunId())
                        .parentInitiatedEventId(state.parentInitiatedEventId())
                        .rootWorkflowId(execution.rootWorkflowId())
                        .build();
        List<HistoryEvent> newEvents =
                WorkflowStarter.startEvents(next, newRunId, now, execution.runId().toString());
        List<ShardTask> newTasks =
                WorkflowStarter.startTasks(next, newRunId, shardId, now, newEvents);
        return ContinuedRun.builder()
                .shardId(shardId)
                .namespaceId(execution.namespaceId())
                .workflowId(execution.workflowId())
                .runId(newRunId)
                .workflowType(workflowType)
                .taskQueue(taskQueue)
                .startTime(now)
                .retentionDays(execution.retentionDays())
                .memoJson(memo.isEmpty() ? null : Json.write(memo))
                .searchAttributesJson(searchAttrs.isEmpty() ? null : Json.write(searchAttrs))
                .buildId(execution.buildId())
                .parentWorkflowId(state.parentWorkflowId())
                .rootWorkflowId(execution.rootWorkflowId())
                .events(newEvents)
                .tasks(newTasks)
                .build();
    }

    private static Map<String, Object> asMap(Object value) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (value instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() != null) {
                    result.put(entry.getKey().toString(), entry.getValue());
                }
            }
        }
        return result;
    }

    private static boolean isStickyPartition(String partitionKey) {
        return partitionKey != null && partitionKey.startsWith("sticky:");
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
