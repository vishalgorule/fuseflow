package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.matching.MatchingFields;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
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
 * Activity task lifecycle: poll starts an attempt, heartbeats update progress, completions and
 * failures apply retry policy, and timers handle activity timeouts and retry backoff.
 */
final class ActivityTaskHandler {

    private final HistorySupport support;

    ActivityTaskHandler(HistorySupport support) {
        this.support = support;
    }

    Optional<PolledActivityTask> poll(
            UUID namespaceId, String taskQueue, String identity, Duration timeout) {
        return poll(
                new PollActivityTaskRequest(
                        namespaceId, taskQueue, null, identity, null, timeout));
    }

    Optional<PolledActivityTask> poll(PollActivityTaskRequest request) {
        HistorySupport.requireText(request.taskQueue(), "taskQueue");
        HistorySupport.requireText(request.identity(), "identity");
        long deadlineNanos = HistorySupport.deadlineNanos(request.timeout());
        while (true) {
            Duration remaining = HistorySupport.remaining(deadlineNanos);
            PollActivityTaskRequest pollRequest =
                    new PollActivityTaskRequest(
                            request.namespaceId(),
                            request.taskQueue(),
                            request.partition(),
                            request.identity(),
                            request.buildId(),
                            remaining);
            Optional<MatchingTask> polled = support.matching().pollActivityTask(pollRequest);
            if (polled.isEmpty()) {
                return Optional.empty();
            }
            Optional<PolledActivityTask> handled =
                    handlePolledActivityTask(polled.get(), request, deadlineNanos);
            if (handled.isPresent()) {
                return handled;
            }
            if (System.nanoTime() >= deadlineNanos) {
                return Optional.empty();
            }
        }
    }

    Optional<PolledActivityTask> handlePolled(
            MatchingTask task, PollActivityTaskRequest request) {
        long deadlineNanos = HistorySupport.deadlineNanos(request.timeout());
        return handlePolledActivityTask(task, request, deadlineNanos);
    }

    private Optional<PolledActivityTask> handlePolledActivityTask(
            MatchingTask task, PollActivityTaskRequest request, long deadlineNanos) {
            while (true) {
                try {
                    Map<String, Object> payload = Json.readMap(task.payloadJson());
                    UUID runId = UUID.fromString(Json.requiredString(payload, MatchingFields.RUN_ID));
                    String workflowId = Json.requiredString(payload, MatchingFields.WORKFLOW_ID);
                    String activityId = Json.requiredString(payload, MatchingFields.ACTIVITY_ID);
                    String activityType = Json.requiredString(payload, MatchingFields.ACTIVITY_TYPE);
                    String workflowType = Json.string(payload, MatchingFields.WORKFLOW_TYPE);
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
                        continue;
                    }
                    ExecutionRecord execution = loaded.execution();
                    WorkflowState state = loaded.state();
                    WorkflowState.PendingActivity pending = state.findByScheduledEventId(scheduledEventId);
                    if (execution.status() != WorkflowStatus.RUNNING
                            || pending == null
                            || !activityId.equals(pending.activityId())
                            || expectedAttempt(pending) != attempt) {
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
                        data.put(HistoryFields.IDENTITY, request.identity());
                        data.put(HistoryFields.ATTEMPT, attempt);
                        data.put(HistoryFields.STARTED_TIME, now.toString());
                        data.put(HistoryFields.MATCHING_TASK_ID, task.taskId().toString());
                        data.put(HistoryFields.QUEUE_NAME, task.queueName());
                        data.put(HistoryFields.PARTITION_KEY, task.partitionKey());
                        HistoryEvent started =
                                new HistoryEvent(
                                        nextEventId, now, EventTypes.ACTIVITY_TASK_STARTED, Json.write(data));
                        state.apply(started);
                        List<ShardTask> tasks = new ArrayList<>();
                        tasks.add(
                                HistorySupport.replicationTask(
                                        execution, List.of(started), now));
                        long startToClose =
                                pending.startToCloseTimeoutMs() > 0
                                        ? pending.startToCloseTimeoutMs()
                                        : HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS;
                        tasks.add(
                                timeoutTimer(
                                        execution,
                                        EventTypes.TIMEOUT_START_TO_CLOSE,
                                        now.plusMillis(startToClose),
                                        now,
                                        scheduledEventId,
                                        startedEventId = nextEventId,
                                        activityId,
                                        attempt));
                        if (pending.heartbeatTimeoutMs() > 0) {
                            tasks.add(
                                    timeoutTimer(
                                            execution,
                                            EventTypes.TIMEOUT_HEARTBEAT,
                                            now.plusMillis(pending.heartbeatTimeoutMs()),
                                            now,
                                            scheduledEventId,
                                            nextEventId,
                                            activityId,
                                            attempt));
                        }
                        ExecutionUpdateRequest update =
                                support.updateBuilder(shardId, rangeId, execution)
                                        .events(List.of(started))
                                        .tasks(tasks)
                                        .snapshot(new ExecutionSnapshot(nextEventId, state.toSnapshotJson(), now))
                                        .build();
                        support.apply(update);
                        startedEventId = nextEventId;
                        pending = state.findByScheduledEventId(scheduledEventId);
                    }
                    TaskToken token =
                            new TaskToken(
                                    TaskToken.KIND_ACTIVITY_TASK,
                                    request.namespaceId(),
                                    workflowId,
                                    runId,
                                    scheduledEventId,
                                    startedEventId,
                                    attempt,
                                    activityId,
                                    task.taskId(),
                                    task.queueName(),
                                    task.partitionKey());
                    Instant startedTime = pending == null || pending.startedTime() == null
                            ? now
                            : pending.startedTime();
                    Instant scheduledTime = pending == null ? task.createdAt() : pending.scheduledTime();
                    Object input =
                            pending != null ? pending.input() : payload.get(MatchingFields.INPUT);
                    Object heartbeatDetails =
                            pending == null ? null : pending.heartbeatDetails();
                    boolean cancelRequested = state.shouldCancelActivity(pending);
                    String retryPolicyJson =
                            pending != null
                                    ? pending.retryPolicyJson()
                                    : Json.string(payload, MatchingFields.RETRY_POLICY_JSON);
                    long scheduleToStart =
                            pending != null
                                    ? pending.scheduleToStartTimeoutMs()
                                    : Json.longValue(
                                            payload, MatchingFields.SCHEDULE_TO_START_TIMEOUT_MS, 0);
                    return Optional.of(
                            new PolledActivityTask(
                                    token.encode(),
                                    request.namespaceId(),
                                    workflowId,
                                    runId,
                                    workflowType,
                                    activityId,
                                    activityType,
                                    Json.string(payload, MatchingFields.TASK_QUEUE),
                                    input,
                                    attempt,
                                    scheduledEventId,
                                    startedEventId,
                                    pending != null && pending.startToCloseTimeoutMs() > 0
                                            ? pending.startToCloseTimeoutMs()
                                            : Json.longValue(
                                                    payload,
                                                    MatchingFields.START_TO_CLOSE_TIMEOUT_MS,
                                                    HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS),
                                    pending != null
                                            ? pending.scheduleToCloseTimeoutMs()
                                            : Json.longValue(
                                                    payload, MatchingFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, 0),
                                    pending != null
                                            ? pending.heartbeatTimeoutMs()
                                            : Json.longValue(
                                                    payload, MatchingFields.HEARTBEAT_TIMEOUT_MS, 0),
                                    retryPolicyJson,
                                    scheduleToStart,
                                    scheduledTime,
                                    startedTime,
                                    heartbeatDetails,
                                    execution.taskQueue(),
                                    cancelRequested,
                                    pending != null
                                            ? pending.idempotencyKey()
                                            : Json.string(payload, MatchingFields.IDEMPOTENCY_KEY)));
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
        data.put(HistoryFields.ATTEMPT, token.attempt());
        data.put(HistoryFields.RETRY_STATE, EventTypes.RETRY_STATE_COMPLETED);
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
                                support, execution, state, events, now));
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
        WorkflowState.PendingActivity pending =
                state.findByScheduledEventId(token.scheduledEventId());
        int failedAttempt =
                pending != null && pending.attempt() > 0 ? pending.attempt() : token.attempt();
        HistorySupport.RetryPolicy policy =
                HistorySupport.parseRetryPolicy(
                        pending == null ? null : pending.retryPolicyJson());
        boolean nonRetryable = HistorySupport.isNonRetryableFailure(failure);
        Long delay =
                HistorySupport.retryDelayMs(policy, failedAttempt, nonRetryable);
        boolean retry = delay != null;

        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SCHEDULED_EVENT_ID, token.scheduledEventId());
        data.put(HistoryFields.STARTED_EVENT_ID, token.startedEventId());
        data.put(HistoryFields.ACTIVITY_ID, token.activityId());
        data.put(HistoryFields.ATTEMPT, failedAttempt);
        data.put(HistoryFields.FAILURE, failure);
        data.put(HistoryFields.LAST_FAILURE, failure);
        data.put(HistoryFields.IDENTITY, identity);
        if (retry) {
            data.put(HistoryFields.RETRY_STATE, EventTypes.RETRY_STATE_RETRY);
            data.put(HistoryFields.RETRY_DELAY_MS, delay);
        } else {
            data.put(
                    HistoryFields.RETRY_STATE,
                    nonRetryable
                            ? EventTypes.RETRY_STATE_NON_RETRYABLE
                            : EventTypes.RETRY_STATE_RETRY_EXHAUSTED);
        }
        HistoryEvent failed =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.ACTIVITY_TASK_FAILED,
                        Json.write(data));
        List<HistoryEvent> events = new ArrayList<>();
        events.add(failed);
        state.apply(failed);
        List<ShardTask> tasks = new ArrayList<>();
        if (retry) {
            int nextAttempt = failedAttempt + 1;
            tasks.add(
                    retryTimer(
                            execution,
                            now.plusMillis(delay),
                            now,
                            token.scheduledEventId(),
                            token.activityId(),
                            nextAttempt));
        } else {
            tasks.addAll(
                    WorkflowTaskScheduler.scheduleIfAbsent(
                            support, execution, state, events, now));
        }
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        commitTransition(context, events, tasks, state, HistorySupport.lastEventId(events), now);
        support.ackMatchingTask(token, MatchingTaskKind.ACTIVITY);
    }

    void respondCanceled(String taskToken, Object details, String identity) {
        ActivityResponseContext context = prepareResponse(taskToken);
        Instant now = support.now();
        TaskToken token = context.token();
        ExecutionRecord execution = context.execution();
        WorkflowState state = context.state();

        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SCHEDULED_EVENT_ID, token.scheduledEventId());
        data.put(HistoryFields.STARTED_EVENT_ID, token.startedEventId());
        data.put(HistoryFields.ACTIVITY_ID, token.activityId());
        data.put(HistoryFields.ATTEMPT, token.attempt());
        data.put(HistoryFields.DETAILS, details);
        data.put(HistoryFields.IDENTITY, identity);
        data.put(HistoryFields.RETRY_STATE, EventTypes.RETRY_STATE_CANCELED);
        HistoryEvent canceled =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.ACTIVITY_TASK_CANCELED,
                        Json.write(data));
        List<HistoryEvent> events = new ArrayList<>();
        events.add(canceled);
        state.apply(canceled);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                support, execution, state, events, now));
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        commitTransition(context, events, tasks, state, HistorySupport.lastEventId(events), now);
        support.ackMatchingTask(token, MatchingTaskKind.ACTIVITY);
    }

    boolean recordHeartbeat(String taskToken, Object details) {
        TaskToken token = decodeActivityToken(taskToken);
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
        Instant now = support.now();
        state.recordHeartbeat(token.activityId(), now, details);
        ExecutionUpdateRequest update =
                support.updateBuilder(shardId, rangeId, execution)
                        .events(List.of())
                        .tasks(List.of())
                        .snapshot(
                                new ExecutionSnapshot(
                                        Math.max(0, execution.nextEventId() - 1),
                                        state.toSnapshotJson(),
                                        now))
                        .build();
        support.apply(update);
        return state.shouldCancelActivity(pending);
    }

    void respondCompletedById(
            UUID namespaceId, String workflowId, UUID runId, String activityId, Object result) {
        TaskToken token = tokenForActivityId(namespaceId, workflowId, runId, activityId);
        respondCompleted(token.encode(), result);
    }

    void respondFailedById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object failure,
            String identity) {
        TaskToken token = tokenForActivityId(namespaceId, workflowId, runId, activityId);
        respondFailed(token.encode(), failure, identity);
    }

    void respondCanceledById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object details,
            String identity) {
        TaskToken token = tokenForActivityId(namespaceId, workflowId, runId, activityId);
        respondCanceled(token.encode(), details, identity);
    }

    void handleTimeoutTimer(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        String timeoutType = Json.string(payload, HistoryFields.TIMEOUT_TYPE);
        if (timeoutType == null) {
            return;
        }
        long scheduledEventId = Json.longValue(payload, HistoryFields.SCHEDULED_EVENT_ID, 0);
        long startedEventId = Json.longValue(payload, HistoryFields.STARTED_EVENT_ID, 0);
        int payloadAttempt = Json.intValue(payload, HistoryFields.ATTEMPT, 1);
        int shardId = support.shardIdFor(task.namespaceId(), task.workflowId());
        long rangeId = support.ensureOwned(shardId);
        LoadedExecution loaded =
                support.load(shardId, task.namespaceId(), task.workflowId(), task.runId());
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        WorkflowState.PendingActivity pending = state.findByScheduledEventId(scheduledEventId);
        if (pending == null) {
            return;
        }
        Instant now = support.now();
        if (!isTimeoutActive(
                timeoutType, pending, payloadAttempt, startedEventId)) {
            return;
        }
        if (EventTypes.TIMEOUT_HEARTBEAT.equals(timeoutType)) {
            long heartbeatTimeout = pending.heartbeatTimeoutMs();
            Instant heartbeatAt =
                    pending.heartbeatAt() == null ? pending.startedTime() : pending.heartbeatAt();
            if (heartbeatAt != null && heartbeatTimeout > 0) {
                Instant nextFire = heartbeatAt.plusMillis(heartbeatTimeout);
                if (nextFire.isAfter(now)) {
                    ShardTask timer =
                            timeoutTimer(
                                    execution,
                                    EventTypes.TIMEOUT_HEARTBEAT,
                                    nextFire,
                                    now,
                                    scheduledEventId,
                                    pending.startedEventId(),
                                    pending.activityId(),
                                    pending.attempt());
                    support.executionStore()
                            .appendShardTasks(shardId, List.of(timer));
                    return;
                }
            }
        }

        int attempt = actualAttempt(timeoutType, pending, payloadAttempt);
        HistorySupport.RetryPolicy policy =
                HistorySupport.parseRetryPolicy(pending.retryPolicyJson());
        boolean scheduleToClose = EventTypes.TIMEOUT_SCHEDULE_TO_CLOSE.equals(timeoutType);
        Long delay =
                scheduleToClose
                        ? null
                        : HistorySupport.retryDelayMs(policy, attempt, false);
        boolean retry = delay != null;
        Object failure = timeoutFailure(timeoutType);

        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        data.put(HistoryFields.STARTED_EVENT_ID, pending.started() ? pending.startedEventId() : 0);
        data.put(HistoryFields.ACTIVITY_ID, pending.activityId());
        data.put(HistoryFields.ATTEMPT, attempt);
        data.put(HistoryFields.TIMEOUT_TYPE, timeoutType);
        data.put(HistoryFields.LAST_FAILURE, failure);
        data.put(HistoryFields.IDENTITY, "history");
        if (retry) {
            data.put(HistoryFields.RETRY_STATE, EventTypes.RETRY_STATE_RETRY);
            data.put(HistoryFields.RETRY_DELAY_MS, delay);
        } else {
            data.put(
                    HistoryFields.RETRY_STATE,
                    scheduleToClose
                            ? EventTypes.RETRY_STATE_SCHEDULE_TO_CLOSE
                            : EventTypes.RETRY_STATE_RETRY_EXHAUSTED);
        }
        HistoryEvent timedOut =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.ACTIVITY_TASK_TIMED_OUT,
                        Json.write(data));
        events.add(timedOut);
        state.apply(timedOut);
        List<ShardTask> tasks = new ArrayList<>();
        if (retry) {
            tasks.add(
                    retryTimer(
                            execution,
                            now.plusMillis(delay),
                            now,
                            scheduledEventId,
                            pending.activityId(),
                            attempt + 1));
        } else {
            tasks.addAll(
                    WorkflowTaskScheduler.scheduleIfAbsent(
                            support, execution, state, events, now));
        }
        tasks.add(HistorySupport.replicationTask(execution, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        ExecutionUpdateRequest update =
                support.updateBuilder(shardId, rangeId, execution)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build();
        support.apply(update);
        support.ackMatchingTask(
                task.namespaceId(),
                task.workflowId(),
                pending.matchingTaskId(),
                pending.queueName(),
                pending.partitionKey(),
                MatchingTaskKind.ACTIVITY);
    }

    void handleRetryTimer(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        long scheduledEventId = Json.longValue(payload, HistoryFields.SCHEDULED_EVENT_ID, 0);
        String activityId = Json.string(payload, HistoryFields.ACTIVITY_ID);
        int nextAttempt = Json.intValue(payload, HistoryFields.ATTEMPT, 1);
        int shardId = support.shardIdFor(task.namespaceId(), task.workflowId());
        support.ensureOwned(shardId);
        LoadedExecution loaded =
                support.load(shardId, task.namespaceId(), task.workflowId(), task.runId());
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        WorkflowState.PendingActivity pending = state.findByScheduledEventId(scheduledEventId);
        if (pending == null
                || pending.started()
                || activityId == null
                || !activityId.equals(pending.activityId())
                || pending.attempt() + 1 != nextAttempt) {
            return;
        }
        Instant now = support.now();
        List<ShardTask> tasks = new ArrayList<>();
        Map<String, Object> transferPayload = new LinkedHashMap<>();
        transferPayload.put(HistoryFields.NAMESPACE_ID, execution.namespaceId().toString());
        transferPayload.put(HistoryFields.WORKFLOW_ID, execution.workflowId());
        transferPayload.put(HistoryFields.RUN_ID, execution.runId().toString());
        transferPayload.put(HistoryFields.WORKFLOW_TYPE, execution.workflowType());
        transferPayload.put(HistoryFields.TASK_QUEUE, pending.taskQueue());
        transferPayload.put(HistoryFields.ACTIVITY_ID, pending.activityId());
        transferPayload.put(HistoryFields.ACTIVITY_TYPE, pending.activityType());
        transferPayload.put(HistoryFields.INPUT, pending.input());
        transferPayload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        transferPayload.put(HistoryFields.ATTEMPT, nextAttempt);
        transferPayload.put(
                HistoryFields.START_TO_CLOSE_TIMEOUT_MS, pending.startToCloseTimeoutMs());
        transferPayload.put(
                HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, pending.scheduleToCloseTimeoutMs());
        transferPayload.put(
                HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS, pending.scheduleToStartTimeoutMs());
        transferPayload.put(HistoryFields.HEARTBEAT_TIMEOUT_MS, pending.heartbeatTimeoutMs());
        transferPayload.put(HistoryFields.RETRY_POLICY_JSON, pending.retryPolicyJson());
        transferPayload.put(HistoryFields.IDEMPOTENCY_KEY, pending.idempotencyKey());
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_ADD_ACTIVITY_TASK)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(now)
                        .payloadJson(Json.write(transferPayload))
                        .createdAt(now)
                        .dedupeKey(
                                "transfer:act:"
                                        + execution.runId()
                                        + ":"
                                        + scheduledEventId
                                        + ":"
                                        + nextAttempt)
                        .build());
        if (pending.scheduleToStartTimeoutMs() > 0) {
            tasks.add(
                    timeoutTimer(
                            execution,
                            EventTypes.TIMEOUT_SCHEDULE_TO_START,
                            now.plusMillis(pending.scheduleToStartTimeoutMs()),
                            now,
                            scheduledEventId,
                            0,
                            pending.activityId(),
                            nextAttempt));
        }
        support.executionStore().appendShardTasks(shardId, tasks);
    }

    private static int expectedAttempt(WorkflowState.PendingActivity pending) {
        return pending.started() ? pending.attempt() : pending.attempt() + 1;
    }

    private static int actualAttempt(
            String timeoutType, WorkflowState.PendingActivity pending, int payloadAttempt) {
        if (EventTypes.TIMEOUT_SCHEDULE_TO_CLOSE.equals(timeoutType)) {
            return Math.max(1, pending.attempt());
        }
        return Math.max(payloadAttempt, pending.attempt());
    }

    private static boolean isTimeoutActive(
            String timeoutType,
            WorkflowState.PendingActivity pending,
            int payloadAttempt,
            long startedEventId) {
        return switch (timeoutType) {
            case EventTypes.TIMEOUT_SCHEDULE_TO_CLOSE -> true;
            case EventTypes.TIMEOUT_SCHEDULE_TO_START ->
                    !pending.started() && pending.attempt() + 1 == payloadAttempt;
            case EventTypes.TIMEOUT_START_TO_CLOSE, EventTypes.TIMEOUT_HEARTBEAT ->
                    pending.started()
                            && pending.attempt() == payloadAttempt
                            && pending.startedEventId() == startedEventId;
            default -> false;
        };
    }

    private static Object timeoutFailure(String timeoutType) {
        Map<String, Object> failure = new LinkedHashMap<>();
        failure.put("errorType", "TimeoutError");
        failure.put("message", "Activity timeout: " + timeoutType);
        failure.put("timeoutType", timeoutType);
        return failure;
    }

    private static ShardTask timeoutTimer(
            ExecutionRecord execution,
            String timeoutType,
            Instant fireAt,
            Instant now,
            long scheduledEventId,
            long startedEventId,
            String activityId,
            int attempt) {
        Map<String, Object> timerPayload = new LinkedHashMap<>();
        timerPayload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        timerPayload.put(HistoryFields.STARTED_EVENT_ID, startedEventId);
        timerPayload.put(HistoryFields.ACTIVITY_ID, activityId);
        timerPayload.put(HistoryFields.ATTEMPT, attempt);
        timerPayload.put(HistoryFields.TIMEOUT_TYPE, timeoutType);
        String dedupe;
        if (EventTypes.TIMEOUT_SCHEDULE_TO_START.equals(timeoutType)) {
            dedupe =
                    "timer:act:s2s:"
                            + execution.runId()
                            + ":"
                            + scheduledEventId
                            + ":"
                            + attempt;
        } else if (EventTypes.TIMEOUT_START_TO_CLOSE.equals(timeoutType)) {
            dedupe =
                    "timer:act:s2c:"
                            + execution.runId()
                            + ":"
                            + scheduledEventId
                            + ":"
                            + attempt;
        } else if (EventTypes.TIMEOUT_HEARTBEAT.equals(timeoutType)) {
            dedupe =
                    "timer:act:hb:"
                            + execution.runId()
                            + ":"
                            + scheduledEventId
                            + ":"
                            + attempt
                            + ":"
                            + fireAt.toEpochMilli();
        } else {
            dedupe =
                    "timer:act:close:"
                            + execution.runId()
                            + ":"
                            + scheduledEventId;
        }
        return HistorySupport.timerTask(
                execution,
                EventTypes.SHARD_TASK_ACTIVITY_TIMEOUT,
                fireAt,
                now,
                dedupe,
                timerPayload);
    }

    private static ShardTask retryTimer(
            ExecutionRecord execution,
            Instant fireAt,
            Instant now,
            long scheduledEventId,
            String activityId,
            int nextAttempt) {
        Map<String, Object> timerPayload = new LinkedHashMap<>();
        timerPayload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        timerPayload.put(HistoryFields.ACTIVITY_ID, activityId);
        timerPayload.put(HistoryFields.ATTEMPT, nextAttempt);
        return HistorySupport.timerTask(
                execution,
                EventTypes.SHARD_TASK_ACTIVITY_RETRY,
                fireAt,
                now,
                "timer:act:retry:"
                        + execution.runId()
                        + ":"
                        + scheduledEventId
                        + ":"
                        + nextAttempt,
                timerPayload);
    }

    private ActivityResponseContext prepareResponse(String taskToken) {
        TaskToken token = decodeActivityToken(taskToken);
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

    private TaskToken tokenForActivityId(
            UUID namespaceId, String workflowId, UUID runId, String activityId) {
        HistorySupport.requireText(workflowId, "workflowId");
        HistorySupport.requireText(activityId, "activityId");
        int shardId = support.shardIdFor(namespaceId, workflowId);
        support.ensureOwned(shardId);
        UUID resolvedRunId = support.resolveRunId(shardId, namespaceId, workflowId, runId);
        LoadedExecution loaded =
                support.load(shardId, namespaceId, workflowId, resolvedRunId);
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Workflow is closed: " + execution.status());
        }
        WorkflowState.PendingActivity pending = loaded.state().findByActivityId(activityId);
        if (pending == null) {
            throw new HistoryException(
                    Code.NOT_FOUND, "Activity not found: " + activityId);
        }
        if (!pending.started()) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Activity is not started: " + activityId);
        }
        return new TaskToken(
                TaskToken.KIND_ACTIVITY_TASK,
                namespaceId,
                workflowId,
                resolvedRunId,
                pending.scheduledEventId(),
                pending.startedEventId(),
                pending.attempt(),
                activityId,
                pending.matchingTaskId(),
                pending.queueName(),
                pending.partitionKey());
    }

    private static TaskToken decodeActivityToken(String taskToken) {
        TaskToken token = TaskToken.decode(taskToken);
        if (!TaskToken.KIND_ACTIVITY_TASK.equals(token.kind())) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Token is not an activity task token");
        }
        return token;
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
