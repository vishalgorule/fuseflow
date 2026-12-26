package io.fuseflow.history.engine;

import io.fuseflow.history.json.Json;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.HistoryEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Mutable workflow state rebuilt from the latest snapshot plus later history events. It tracks the
 * open workflow task, sticky routing hint, and pending activities across retries and timeouts.
 */
final class WorkflowState {

    private OpenWorkflowTask openWorkflowTask;
    private final Map<String, PendingActivity> pendingActivities = new LinkedHashMap<>();
    private final Map<String, PendingTimer> pendingTimers = new LinkedHashMap<>();
    private final Map<Long, PendingChild> pendingChildren = new LinkedHashMap<>();
    private final Map<String, UpdateRecord> updates = new LinkedHashMap<>();
    private boolean cancelRequested;
    private long cancelRequestedEventId;
    private String parentWorkflowId;
    private UUID parentRunId;
    private long parentInitiatedEventId;
    private long workflowRunTimeoutMs;
    private long workflowExecutionTimeoutMs;
    private final Map<String, Object> searchAttributes = new LinkedHashMap<>();
    private String stickyQueueName;
    private long stickyTimeoutMs = HistorySupport.DEFAULT_STICKY_TIMEOUT_MS;
    private long workflowTaskTimeoutMs = HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS;
    private long lastStartedEventId;

    static WorkflowState from(ExecutionLoad load) {
        WorkflowState state = new WorkflowState();
        if (load.snapshot() != null) {
            state.applySnapshot(load.snapshot().stateJson());
        }
        for (HistoryEvent event : load.events()) {
            state.apply(event);
        }
        return state;
    }

    OpenWorkflowTask openWorkflowTask() {
        return openWorkflowTask;
    }

    boolean hasOpenWorkflowTask() {
        return openWorkflowTask != null;
    }

    String stickyQueueName() {
        return stickyQueueName;
    }

    long stickyTimeoutMs() {
        return stickyTimeoutMs;
    }

    boolean cancelRequested() {
        return cancelRequested;
    }

    boolean shouldCancelActivity(PendingActivity activity) {
        if (activity == null) {
            return cancelRequested;
        }
        return activity.cancelRequested()
                || (cancelRequested
                        && (cancelRequestedEventId <= 0
                                || activity.scheduledEventId() < cancelRequestedEventId));
    }

    String parentWorkflowId() {
        return parentWorkflowId;
    }

    UUID parentRunId() {
        return parentRunId;
    }

    long parentInitiatedEventId() {
        return parentInitiatedEventId;
    }

    long workflowRunTimeoutMs() {
        return workflowRunTimeoutMs;
    }

    long workflowExecutionTimeoutMs() {
        return workflowExecutionTimeoutMs;
    }

    Map<String, Object> searchAttributes() {
        return Map.copyOf(searchAttributes);
    }

    List<PendingTimer> pendingTimers() {
        return List.copyOf(pendingTimers.values());
    }

    PendingTimer findTimer(String timerId) {
        return pendingTimers.get(timerId);
    }

    List<PendingChild> pendingChildren() {
        return List.copyOf(pendingChildren.values());
    }

    PendingChild findChildByInitiatedEventId(long initiatedEventId) {
        return pendingChildren.get(initiatedEventId);
    }

    UpdateRecord findUpdate(String updateId) {
        return updates.get(updateId);
    }

    List<UpdateRecord> pendingUpdateRequests() {
        List<UpdateRecord> result = new ArrayList<>();
        for (UpdateRecord update : updates.values()) {
            if (HistoryFields.UPDATE_REQUESTED.equals(update.status())) {
                result.add(update);
            }
        }
        return result;
    }

    void recordUpdateRequest(String updateId, String name, Object input, String requestId) {
        if (updates.containsKey(updateId)) {
            return;
        }
        updates.put(
                updateId,
                new UpdateRecord(
                        updateId,
                        name,
                        input,
                        requestId,
                        HistoryFields.UPDATE_REQUESTED,
                        null,
                        null,
                        0,
                        0,
                        0));
    }

    boolean hasStickyHint() {
        return stickyQueueName != null && !stickyQueueName.isBlank();
    }

    long workflowTaskTimeoutMs() {
        return workflowTaskTimeoutMs;
    }

    long lastStartedEventId() {
        return lastStartedEventId;
    }

    void setStickyHint(String queueName, long timeoutMs) {
        if (queueName == null || queueName.isBlank()) {
            stickyQueueName = null;
            return;
        }
        stickyQueueName = queueName;
        stickyTimeoutMs = timeoutMs <= 0 ? HistorySupport.DEFAULT_STICKY_TIMEOUT_MS : timeoutMs;
    }

    void clearStickyHint() {
        stickyQueueName = null;
    }

    PendingActivity findByScheduledEventId(long scheduledEventId) {
        for (PendingActivity activity : pendingActivities.values()) {
            if (activity.scheduledEventId() == scheduledEventId) {
                return activity;
            }
        }
        return null;
    }

    PendingActivity findByActivityId(String activityId) {
        return pendingActivities.get(activityId);
    }

    Set<String> pendingActivityIds() {
        return Set.copyOf(pendingActivities.keySet());
    }

    List<PendingActivity> pendingActivities() {
        return List.copyOf(pendingActivities.values());
    }

    void recordHeartbeat(String activityId, Instant now, Object details) {
        PendingActivity activity = pendingActivities.get(activityId);
        if (activity == null) {
            return;
        }
        pendingActivities.put(
                activityId,
                activity.withHeartbeat(now, details));
    }

    void clear() {
        openWorkflowTask = null;
        pendingActivities.clear();
        pendingTimers.clear();
        pendingChildren.clear();
        updates.clear();
        cancelRequested = false;
        cancelRequestedEventId = 0;
        stickyQueueName = null;
    }

    void apply(HistoryEvent event) {
        Map<String, Object> data = Json.readMap(event.dataJson());
        switch (event.eventType()) {
            case EventTypes.WORKFLOW_EXECUTION_STARTED -> {
                workflowTaskTimeoutMs =
                        Json.longValue(
                                data,
                                HistoryFields.WORKFLOW_TASK_TIMEOUT_MS,
                                HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS);
                if (workflowTaskTimeoutMs <= 0) {
                    workflowTaskTimeoutMs = HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS;
                }
                workflowRunTimeoutMs =
                        Json.longValue(data, HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, 0);
                workflowExecutionTimeoutMs =
                        Json.longValue(data, HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS, 0);
                parentWorkflowId = Json.string(data, HistoryFields.PARENT_WORKFLOW_ID);
                parentRunId = parseUuid(Json.string(data, HistoryFields.PARENT_RUN_ID));
                parentInitiatedEventId =
                        Json.longValue(data, HistoryFields.PARENT_INITIATED_EVENT_ID, 0);
                Object attrs = data.get(HistoryFields.SEARCH_ATTRIBUTES);
                if (attrs instanceof Map<?, ?> map) {
                    for (Map.Entry<?, ?> entry : map.entrySet()) {
                        if (entry.getKey() != null) {
                            searchAttributes.put(entry.getKey().toString(), entry.getValue());
                        }
                    }
                }
            }
            case EventTypes.WORKFLOW_EXECUTION_SIGNALED -> {
                // Signals are delivered through history replay.
            }
            case EventTypes.WORKFLOW_EXECUTION_CANCEL_REQUESTED -> {
                cancelRequested = true;
                cancelRequestedEventId = event.eventId();
            }
            case EventTypes.TIMER_STARTED -> {
                String timerId = Json.requiredString(data, HistoryFields.TIMER_ID);
                String fireAt = Json.string(data, HistoryFields.FIRE_AT);
                Instant fireTime = parseInstant(fireAt);
                long timeoutMs =
                        Json.longValue(data, HistoryFields.START_TO_FIRE_TIMEOUT_MS, 0);
                if (fireTime == null && timeoutMs > 0) {
                    fireTime = event.eventTime().plusMillis(timeoutMs);
                }
                pendingTimers.put(
                        timerId,
                        new PendingTimer(
                                timerId,
                                event.eventId(),
                                fireTime,
                                timeoutMs,
                                Json.string(data, HistoryFields.IDENTITY)));
            }
            case EventTypes.TIMER_FIRED ->
                    pendingTimers.remove(Json.requiredString(data, HistoryFields.TIMER_ID));
            case EventTypes.TIMER_CANCELED ->
                    pendingTimers.remove(Json.requiredString(data, HistoryFields.TIMER_ID));
            case EventTypes.ACTIVITY_TASK_CANCEL_REQUESTED -> {
                PendingActivity activity =
                        findByScheduledEventId(
                                Json.longValue(data, HistoryFields.SCHEDULED_EVENT_ID, 0));
                if (activity != null) {
                    pendingActivities.put(
                            activity.activityId(), activity.withCancelRequested());
                }
            }
            case EventTypes.WORKFLOW_EXECUTION_UPDATE_ACCEPTED -> {
                String updateId = Json.requiredString(data, HistoryFields.UPDATE_ID);
                UpdateRecord previous = updates.get(updateId);
                updates.put(
                        updateId,
                        new UpdateRecord(
                                updateId,
                                previous == null
                                        ? Json.string(data, HistoryFields.UPDATE_NAME)
                                        : previous.name(),
                                previous == null
                                        ? data.get(HistoryFields.INPUT)
                                        : previous.input(),
                                previous == null
                                        ? Json.string(data, HistoryFields.REQUEST_ID)
                                        : previous.requestId(),
                                HistoryFields.UPDATE_ACCEPTED,
                                previous == null ? null : previous.result(),
                                previous == null ? null : previous.failure(),
                                event.eventId(),
                                0,
                                0));
            }
            case EventTypes.WORKFLOW_EXECUTION_UPDATE_REJECTED -> {
                String updateId = Json.requiredString(data, HistoryFields.UPDATE_ID);
                UpdateRecord previous = updates.get(updateId);
                updates.put(
                        updateId,
                        new UpdateRecord(
                                updateId,
                                previous == null
                                        ? Json.string(data, HistoryFields.UPDATE_NAME)
                                        : previous.name(),
                                previous == null
                                        ? data.get(HistoryFields.INPUT)
                                        : previous.input(),
                                previous == null
                                        ? Json.string(data, HistoryFields.REQUEST_ID)
                                        : previous.requestId(),
                                HistoryFields.UPDATE_REJECTED,
                                previous == null ? null : previous.result(),
                                data.get(HistoryFields.FAILURE),
                                previous == null ? 0 : previous.acceptedEventId(),
                                0,
                                event.eventId()));
            }
            case EventTypes.WORKFLOW_EXECUTION_UPDATE_COMPLETED -> {
                String updateId = Json.requiredString(data, HistoryFields.UPDATE_ID);
                UpdateRecord previous = updates.get(updateId);
                Object result = data.get(HistoryFields.RESULT);
                Object failure = data.get(HistoryFields.FAILURE);
                updates.put(
                        updateId,
                        new UpdateRecord(
                                updateId,
                                previous == null
                                        ? Json.string(data, HistoryFields.UPDATE_NAME)
                                        : previous.name(),
                                previous == null
                                        ? data.get(HistoryFields.INPUT)
                                        : previous.input(),
                                previous == null
                                        ? Json.string(data, HistoryFields.REQUEST_ID)
                                        : previous.requestId(),
                                HistoryFields.UPDATE_COMPLETED,
                                result,
                                failure,
                                previous == null ? 0 : previous.acceptedEventId(),
                                event.eventId(),
                                0));
            }
            case EventTypes.START_CHILD_WORKFLOW_EXECUTION_INITIATED -> {
                String childWorkflowId = Json.requiredString(data, HistoryFields.CHILD_WORKFLOW_ID);
                pendingChildren.put(
                        event.eventId(),
                        new PendingChild(
                                event.eventId(),
                                childWorkflowId,
                                Json.string(data, HistoryFields.WORKFLOW_TYPE),
                                Json.string(data, HistoryFields.TASK_QUEUE),
                                Json.string(data, HistoryFields.PARENT_CLOSE_POLICY),
                                false,
                                null));
            }
            case EventTypes.CHILD_WORKFLOW_EXECUTION_STARTED -> {
                long initiated = Json.longValue(data, HistoryFields.INITIATED_EVENT_ID, 0);
                PendingChild child = pendingChildren.get(initiated);
                if (child != null) {
                    pendingChildren.put(
                            initiated,
                            new PendingChild(
                                    child.initiatedEventId(),
                                    child.childWorkflowId(),
                                    child.workflowType(),
                                    child.taskQueue(),
                                    child.parentClosePolicy(),
                                    true,
                                    parseUuid(Json.string(data, HistoryFields.RUN_ID))));
                }
            }
            case EventTypes.START_CHILD_WORKFLOW_EXECUTION_FAILED,
                 EventTypes.CHILD_WORKFLOW_EXECUTION_COMPLETED,
                 EventTypes.CHILD_WORKFLOW_EXECUTION_FAILED,
                 EventTypes.CHILD_WORKFLOW_EXECUTION_CANCELED,
                 EventTypes.CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
                 EventTypes.CHILD_WORKFLOW_EXECUTION_TERMINATED ->
                    pendingChildren.remove(
                            Json.longValue(data, HistoryFields.INITIATED_EVENT_ID, 0));
            case EventTypes.UPSERT_WORKFLOW_SEARCH_ATTRIBUTES -> {
                Object attrs = data.get(HistoryFields.SEARCH_ATTRIBUTES);
                if (attrs instanceof Map<?, ?> map) {
                    for (Map.Entry<?, ?> entry : map.entrySet()) {
                        if (entry.getKey() != null && entry.getValue() != null) {
                            searchAttributes.put(entry.getKey().toString(), entry.getValue());
                        }
                    }
                }
            }
            case EventTypes.WORKFLOW_TASK_SCHEDULED -> {
                String queue = Json.string(data, HistoryFields.TASK_QUEUE);
                int attempt = Json.intValue(data, HistoryFields.ATTEMPT, 1);
                String stickyQueue = Json.string(data, HistoryFields.STICKY_QUEUE_NAME);
                boolean sticky =
                        Json.boolValue(data, HistoryFields.STICKY, false)
                                || (stickyQueue != null && !stickyQueue.isBlank());
                long stickyTimeout =
                        Json.longValue(
                                data,
                                HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS,
                                HistorySupport.DEFAULT_STICKY_TIMEOUT_MS);
                long previousStarted =
                        Json.longValue(data, HistoryFields.PREVIOUS_STARTED_EVENT_ID, 0);
                openWorkflowTask =
                        new OpenWorkflowTask(
                                event.eventId(),
                                attempt,
                                queue,
                                false,
                                0,
                                null,
                                previousStarted,
                                sticky,
                                stickyQueue == null || stickyQueue.isBlank() ? null : stickyQueue,
                                stickyTimeout,
                                null,
                                null,
                                null);
            }
            case EventTypes.WORKFLOW_TASK_STARTED -> {
                if (openWorkflowTask != null) {
                    int attempt =
                            Json.intValue(
                                    data, HistoryFields.ATTEMPT, openWorkflowTask.attempt());
                    UUID matchingTaskId = parseUuid(Json.string(data, HistoryFields.MATCHING_TASK_ID));
                    openWorkflowTask =
                            new OpenWorkflowTask(
                                    openWorkflowTask.scheduledEventId(),
                                    attempt,
                                    openWorkflowTask.taskQueue(),
                                    true,
                                    event.eventId(),
                                    event.eventTime(),
                                    openWorkflowTask.previousStartedEventId(),
                                    openWorkflowTask.sticky(),
                                    openWorkflowTask.stickyQueueName(),
                                    openWorkflowTask.stickyTimeoutMs(),
                                    matchingTaskId,
                                    Json.string(data, HistoryFields.QUEUE_NAME),
                                    Json.string(data, HistoryFields.PARTITION_KEY));
                }
                lastStartedEventId = event.eventId();
            }
            case EventTypes.WORKFLOW_TASK_COMPLETED,
                 EventTypes.WORKFLOW_TASK_FAILED,
                 EventTypes.WORKFLOW_TASK_TIMED_OUT -> openWorkflowTask = null;
            case EventTypes.ACTIVITY_TASK_SCHEDULED -> {
                String activityId = Json.requiredString(data, HistoryFields.ACTIVITY_ID);
                String retryPolicy = null;
                Object retryPolicyValue = data.get(HistoryFields.RETRY_POLICY);
                if (retryPolicyValue != null) {
                    retryPolicy =
                            retryPolicyValue instanceof String text
                                    ? text
                                    : Json.write(retryPolicyValue);
                }
                pendingActivities.put(
                        activityId,
                        new PendingActivity(
                                activityId,
                                Json.string(data, HistoryFields.ACTIVITY_TYPE),
                                Json.string(data, HistoryFields.TASK_QUEUE),
                                event.eventId(),
                                0,
                                false,
                                0,
                                data.get(HistoryFields.INPUT),
                                Json.longValue(data, HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS, 0),
                                Json.longValue(
                                        data,
                                        HistoryFields.START_TO_CLOSE_TIMEOUT_MS,
                                        HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS),
                                Json.longValue(data, HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, 0),
                                Json.longValue(data, HistoryFields.HEARTBEAT_TIMEOUT_MS, 0),
                                retryPolicy,
                                Json.string(data, HistoryFields.IDEMPOTENCY_KEY),
                                event.eventTime(),
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false));
            }
            case EventTypes.ACTIVITY_TASK_STARTED -> {
                PendingActivity activity =
                        findByScheduledEventId(
                                Json.longValue(data, HistoryFields.SCHEDULED_EVENT_ID, 0));
                if (activity != null) {
                    Object lastFailure =
                            data.containsKey(HistoryFields.LAST_FAILURE)
                                    ? data.get(HistoryFields.LAST_FAILURE)
                                    : activity.lastFailure();
                    Object heartbeatDetails =
                            data.containsKey(HistoryFields.HEARTBEAT_DETAILS)
                                    ? data.get(HistoryFields.HEARTBEAT_DETAILS)
                                    : activity.heartbeatDetails();
                    pendingActivities.put(
                            activity.activityId(),
                            activity.withStart(
                                    Json.intValue(data, HistoryFields.ATTEMPT, activity.attempt() + 1),
                                    event.eventId(),
                                    event.eventTime(),
                                    parseUuid(Json.string(data, HistoryFields.MATCHING_TASK_ID)),
                                    Json.string(data, HistoryFields.QUEUE_NAME),
                                    Json.string(data, HistoryFields.PARTITION_KEY),
                                    lastFailure,
                                    heartbeatDetails));
                }
            }
            case EventTypes.ACTIVITY_TASK_COMPLETED -> {
                PendingActivity activity =
                        findByScheduledEventId(
                                Json.longValue(data, HistoryFields.SCHEDULED_EVENT_ID, 0));
                if (activity != null) {
                    pendingActivities.remove(activity.activityId());
                }
            }
            case EventTypes.ACTIVITY_TASK_FAILED,
                 EventTypes.ACTIVITY_TASK_CANCELED,
                 EventTypes.ACTIVITY_TASK_TIMED_OUT -> {
                PendingActivity activity =
                        findByScheduledEventId(
                                Json.longValue(data, HistoryFields.SCHEDULED_EVENT_ID, 0));
                if (activity == null) {
                    break;
                }
                String retryState = Json.string(data, HistoryFields.RETRY_STATE);
                if (EventTypes.RETRY_STATE_RETRY.equals(retryState)) {
                    int eventAttempt =
                            Json.intValue(data, HistoryFields.ATTEMPT, activity.attempt());
                    int attempt = Math.max(activity.attempt(), eventAttempt);
                    long delay =
                            Math.max(
                                    0,
                                    Json.longValue(data, HistoryFields.RETRY_DELAY_MS, 0));
                    Object lastFailure =
                            data.containsKey(HistoryFields.LAST_FAILURE)
                                    ? data.get(HistoryFields.LAST_FAILURE)
                                    : data.get(HistoryFields.FAILURE);
                    Object heartbeatDetails =
                            data.containsKey(HistoryFields.HEARTBEAT_DETAILS)
                                    ? data.get(HistoryFields.HEARTBEAT_DETAILS)
                                    : activity.heartbeatDetails();
                    pendingActivities.put(
                            activity.activityId(),
                            activity.withRetryWait(
                                    attempt,
                                    event.eventTime().plusMillis(delay),
                                    lastFailure,
                                    heartbeatDetails));
                } else {
                    pendingActivities.remove(activity.activityId());
                }
            }
            default -> {
                // Other events do not change the M3 state.
            }
        }
    }

    String toSnapshotJson() {
        Map<String, Object> state = new LinkedHashMap<>();
        state.put(HistoryFields.STICKY_QUEUE_NAME, stickyQueueName);
        state.put(HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS, stickyTimeoutMs);
        state.put(HistoryFields.WORKFLOW_TASK_TIMEOUT_MS, workflowTaskTimeoutMs);
        state.put(HistoryFields.LAST_STARTED_EVENT_ID, lastStartedEventId);
        state.put(HistoryFields.CANCEL_REQUESTED_FLAG, cancelRequested);
        state.put(HistoryFields.CANCEL_REQUESTED_EVENT_ID, cancelRequestedEventId);
        state.put(HistoryFields.PARENT_WORKFLOW_ID, parentWorkflowId);
        state.put(
                HistoryFields.PARENT_RUN_ID, parentRunId == null ? null : parentRunId.toString());
        state.put(HistoryFields.PARENT_INITIATED_EVENT_ID, parentInitiatedEventId);
        state.put(HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, workflowRunTimeoutMs);
        state.put(HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS, workflowExecutionTimeoutMs);
        state.put(HistoryFields.SEARCH_ATTRIBUTES, new LinkedHashMap<>(searchAttributes));
        if (openWorkflowTask == null) {
            state.put(HistoryFields.OPEN_WORKFLOW_TASK, null);
        } else {
            Map<String, Object> task = new LinkedHashMap<>();
            task.put(HistoryFields.SCHEDULED_EVENT_ID, openWorkflowTask.scheduledEventId());
            task.put(HistoryFields.ATTEMPT, openWorkflowTask.attempt());
            task.put(HistoryFields.TASK_QUEUE, openWorkflowTask.taskQueue());
            task.put(HistoryFields.STARTED, openWorkflowTask.started());
            task.put(HistoryFields.STARTED_EVENT_ID, openWorkflowTask.startedEventId());
            task.put(
                    HistoryFields.STARTED_TIME,
                    openWorkflowTask.startedTime() == null
                            ? null
                            : openWorkflowTask.startedTime().toString());
            task.put(
                    HistoryFields.PREVIOUS_STARTED_EVENT_ID,
                    openWorkflowTask.previousStartedEventId());
            task.put(HistoryFields.STICKY, openWorkflowTask.sticky());
            task.put(HistoryFields.STICKY_QUEUE_NAME, openWorkflowTask.stickyQueueName());
            task.put(
                    HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS,
                    openWorkflowTask.stickyTimeoutMs());
            task.put(
                    HistoryFields.MATCHING_TASK_ID,
                    openWorkflowTask.matchingTaskId() == null
                            ? null
                            : openWorkflowTask.matchingTaskId().toString());
            task.put(HistoryFields.QUEUE_NAME, openWorkflowTask.queueName());
            task.put(HistoryFields.PARTITION_KEY, openWorkflowTask.partitionKey());
            state.put(HistoryFields.OPEN_WORKFLOW_TASK, task);
        }
        List<Map<String, Object>> activities = new ArrayList<>();
        for (PendingActivity activity : pendingActivities.values()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put(HistoryFields.ACTIVITY_ID, activity.activityId());
            item.put(HistoryFields.ACTIVITY_TYPE, activity.activityType());
            item.put(HistoryFields.TASK_QUEUE, activity.taskQueue());
            item.put(HistoryFields.SCHEDULED_EVENT_ID, activity.scheduledEventId());
            item.put(HistoryFields.ATTEMPT, activity.attempt());
            item.put(HistoryFields.STARTED, activity.started());
            item.put(HistoryFields.STARTED_EVENT_ID, activity.startedEventId());
            item.put(HistoryFields.INPUT, activity.input());
            item.put(HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS, activity.scheduleToStartTimeoutMs());
            item.put(HistoryFields.START_TO_CLOSE_TIMEOUT_MS, activity.startToCloseTimeoutMs());
            item.put(HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, activity.scheduleToCloseTimeoutMs());
            item.put(HistoryFields.HEARTBEAT_TIMEOUT_MS, activity.heartbeatTimeoutMs());
            item.put(HistoryFields.RETRY_POLICY_JSON, activity.retryPolicyJson());
            item.put(HistoryFields.IDEMPOTENCY_KEY, activity.idempotencyKey());
            item.put(HistoryFields.SCHEDULED_TIME, instantText(activity.scheduledTime()));
            item.put(HistoryFields.STARTED_TIME, instantText(activity.startedTime()));
            item.put(HistoryFields.HEARTBEAT_AT, instantText(activity.heartbeatAt()));
            item.put(HistoryFields.HEARTBEAT_DETAILS, activity.heartbeatDetails());
            item.put(HistoryFields.LAST_FAILURE, activity.lastFailure());
            item.put(
                    HistoryFields.MATCHING_TASK_ID,
                    activity.matchingTaskId() == null
                            ? null
                            : activity.matchingTaskId().toString());
            item.put(HistoryFields.QUEUE_NAME, activity.queueName());
            item.put(HistoryFields.PARTITION_KEY, activity.partitionKey());
            item.put(HistoryFields.NEXT_ATTEMPT_AT, instantText(activity.retryAt()));
            item.put(HistoryFields.CANCEL_REQUESTED, activity.cancelRequested());
            activities.add(item);
        }
        state.put(HistoryFields.PENDING_ACTIVITIES, activities);
        List<Map<String, Object>> timers = new ArrayList<>();
        for (PendingTimer timer : pendingTimers.values()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put(HistoryFields.TIMER_ID, timer.timerId());
            item.put(HistoryFields.STARTED_EVENT_ID, timer.startedEventId());
            item.put(HistoryFields.FIRE_AT, instantText(timer.fireAt()));
            item.put(HistoryFields.START_TO_FIRE_TIMEOUT_MS, timer.timeoutMs());
            item.put(HistoryFields.IDENTITY, timer.identity());
            timers.add(item);
        }
        state.put(HistoryFields.PENDING_TIMERS, timers);
        List<Map<String, Object>> children = new ArrayList<>();
        for (PendingChild child : pendingChildren.values()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put(HistoryFields.INITIATED_EVENT_ID, child.initiatedEventId());
            item.put(HistoryFields.CHILD_WORKFLOW_ID, child.childWorkflowId());
            item.put(HistoryFields.WORKFLOW_TYPE, child.workflowType());
            item.put(HistoryFields.TASK_QUEUE, child.taskQueue());
            item.put(HistoryFields.PARENT_CLOSE_POLICY, child.parentClosePolicy());
            item.put(HistoryFields.STARTED, child.started());
            item.put(HistoryFields.RUN_ID, child.runId() == null ? null : child.runId().toString());
            children.add(item);
        }
        state.put(HistoryFields.PENDING_CHILDREN, children);
        List<Map<String, Object>> updateList = new ArrayList<>();
        for (UpdateRecord update : updates.values()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put(HistoryFields.UPDATE_ID, update.updateId());
            item.put(HistoryFields.UPDATE_NAME, update.name());
            item.put(HistoryFields.INPUT, update.input());
            item.put(HistoryFields.REQUEST_ID, update.requestId());
            item.put(HistoryFields.UPDATE_STATUS, update.status());
            item.put(HistoryFields.RESULT, update.result());
            item.put(HistoryFields.FAILURE, update.failure());
            item.put(HistoryFields.ACCEPTED_EVENT_ID, update.acceptedEventId());
            item.put(HistoryFields.COMPLETED_EVENT_ID, update.completedEventId());
            item.put(HistoryFields.REJECTED_EVENT_ID, update.rejectedEventId());
            updateList.add(item);
        }
        state.put(HistoryFields.UPDATES, updateList);
        return Json.write(state);
    }

    @SuppressWarnings("unchecked")
    private void applySnapshot(String json) {
        Map<String, Object> state = Json.readMap(json);
        stickyQueueName = Json.string(state, HistoryFields.STICKY_QUEUE_NAME);
        stickyTimeoutMs =
                Json.longValue(
                        state,
                        HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS,
                        HistorySupport.DEFAULT_STICKY_TIMEOUT_MS);
        workflowTaskTimeoutMs =
                Json.longValue(
                        state,
                        HistoryFields.WORKFLOW_TASK_TIMEOUT_MS,
                        HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS);
        lastStartedEventId = Json.longValue(state, HistoryFields.LAST_STARTED_EVENT_ID, 0);
        cancelRequested = Json.boolValue(state, HistoryFields.CANCEL_REQUESTED_FLAG, false);
        cancelRequestedEventId = Json.longValue(state, HistoryFields.CANCEL_REQUESTED_EVENT_ID, 0);
        parentWorkflowId = Json.string(state, HistoryFields.PARENT_WORKFLOW_ID);
        parentRunId = parseUuid(Json.string(state, HistoryFields.PARENT_RUN_ID));
        parentInitiatedEventId =
                Json.longValue(state, HistoryFields.PARENT_INITIATED_EVENT_ID, 0);
        workflowRunTimeoutMs = Json.longValue(state, HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, 0);
        workflowExecutionTimeoutMs =
                Json.longValue(state, HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS, 0);
        Object snapshotAttrs = state.get(HistoryFields.SEARCH_ATTRIBUTES);
        if (snapshotAttrs instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() != null) {
                    searchAttributes.put(entry.getKey().toString(), entry.getValue());
                }
            }
        }
        Object timersValue = state.get(HistoryFields.PENDING_TIMERS);
        if (timersValue instanceof List<?> list) {
            for (Object itemValue : list) {
                if (itemValue instanceof Map<?, ?> itemMap) {
                    Map<String, Object> item = (Map<String, Object>) itemMap;
                    String timerId = Json.requiredString(item, HistoryFields.TIMER_ID);
                    pendingTimers.put(
                            timerId,
                            new PendingTimer(
                                    timerId,
                                    Json.longValue(item, HistoryFields.STARTED_EVENT_ID, 0),
                                    parseInstant(Json.string(item, HistoryFields.FIRE_AT)),
                                    Json.longValue(
                                            item, HistoryFields.START_TO_FIRE_TIMEOUT_MS, 0),
                                    Json.string(item, HistoryFields.IDENTITY)));
                }
            }
        }
        Object childrenValue = state.get(HistoryFields.PENDING_CHILDREN);
        if (childrenValue instanceof List<?> list) {
            for (Object itemValue : list) {
                if (itemValue instanceof Map<?, ?> itemMap) {
                    Map<String, Object> item = (Map<String, Object>) itemMap;
                    long initiatedId =
                            Json.longValue(item, HistoryFields.INITIATED_EVENT_ID, 0);
                    pendingChildren.put(
                            initiatedId,
                            new PendingChild(
                                    initiatedId,
                                    Json.string(item, HistoryFields.CHILD_WORKFLOW_ID),
                                    Json.string(item, HistoryFields.WORKFLOW_TYPE),
                                    Json.string(item, HistoryFields.TASK_QUEUE),
                                    Json.string(item, HistoryFields.PARENT_CLOSE_POLICY),
                                    Json.boolValue(item, HistoryFields.STARTED, false),
                                    parseUuid(Json.string(item, HistoryFields.RUN_ID))));
                }
            }
        }
        Object updatesValue = state.get(HistoryFields.UPDATES);
        if (updatesValue instanceof List<?> list) {
            for (Object itemValue : list) {
                if (itemValue instanceof Map<?, ?> itemMap) {
                    Map<String, Object> item = (Map<String, Object>) itemMap;
                    String updateId = Json.requiredString(item, HistoryFields.UPDATE_ID);
                    updates.put(
                            updateId,
                            new UpdateRecord(
                                    updateId,
                                    Json.string(item, HistoryFields.UPDATE_NAME),
                                    item.get(HistoryFields.INPUT),
                                    Json.string(item, HistoryFields.REQUEST_ID),
                                    Json.string(item, HistoryFields.UPDATE_STATUS),
                                    item.get(HistoryFields.RESULT),
                                    item.get(HistoryFields.FAILURE),
                                    Json.longValue(item, HistoryFields.ACCEPTED_EVENT_ID, 0),
                                    Json.longValue(item, HistoryFields.COMPLETED_EVENT_ID, 0),
                                    Json.longValue(item, HistoryFields.REJECTED_EVENT_ID, 0)));
                }
            }
        }
        Object taskValue = state.get(HistoryFields.OPEN_WORKFLOW_TASK);
        if (taskValue instanceof Map<?, ?> taskMap) {
            Map<String, Object> task = (Map<String, Object>) taskMap;
            String startedTime = Json.string(task, HistoryFields.STARTED_TIME);
            openWorkflowTask =
                    new OpenWorkflowTask(
                            Json.longValue(task, HistoryFields.SCHEDULED_EVENT_ID, 0),
                            Json.intValue(task, HistoryFields.ATTEMPT, 1),
                            Json.string(task, HistoryFields.TASK_QUEUE),
                            Json.boolValue(task, HistoryFields.STARTED, false),
                            Json.longValue(task, HistoryFields.STARTED_EVENT_ID, 0),
                            startedTime == null ? null : Instant.parse(startedTime),
                            Json.longValue(task, HistoryFields.PREVIOUS_STARTED_EVENT_ID, 0),
                            Json.boolValue(task, HistoryFields.STICKY, false),
                            Json.string(task, HistoryFields.STICKY_QUEUE_NAME),
                            Json.longValue(
                                    task,
                                    HistoryFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS,
                                    HistorySupport.DEFAULT_STICKY_TIMEOUT_MS),
                            parseUuid(Json.string(task, HistoryFields.MATCHING_TASK_ID)),
                            Json.string(task, HistoryFields.QUEUE_NAME),
                            Json.string(task, HistoryFields.PARTITION_KEY));
        }
        Object activitiesValue = state.get(HistoryFields.PENDING_ACTIVITIES);
        if (activitiesValue instanceof List<?> list) {
            for (Object itemValue : list) {
                if (itemValue instanceof Map<?, ?> itemMap) {
                    Map<String, Object> item = (Map<String, Object>) itemMap;
                    String activityId = Json.requiredString(item, HistoryFields.ACTIVITY_ID);
                    pendingActivities.put(
                            activityId,
                            new PendingActivity(
                                    activityId,
                                    Json.string(item, HistoryFields.ACTIVITY_TYPE),
                                    Json.string(item, HistoryFields.TASK_QUEUE),
                                    Json.longValue(item, HistoryFields.SCHEDULED_EVENT_ID, 0),
                                    Json.intValue(item, HistoryFields.ATTEMPT, 0),
                                    Json.boolValue(item, HistoryFields.STARTED, false),
                                    Json.longValue(item, HistoryFields.STARTED_EVENT_ID, 0),
                                    item.get(HistoryFields.INPUT),
                                    Json.longValue(
                                            item, HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS, 0),
                                    Json.longValue(
                                            item,
                                            HistoryFields.START_TO_CLOSE_TIMEOUT_MS,
                                            HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS),
                                    Json.longValue(
                                            item, HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, 0),
                                    Json.longValue(item, HistoryFields.HEARTBEAT_TIMEOUT_MS, 0),
                                    Json.string(item, HistoryFields.RETRY_POLICY_JSON),
                                    Json.string(item, HistoryFields.IDEMPOTENCY_KEY),
                                    parseInstant(Json.string(item, HistoryFields.SCHEDULED_TIME)),
                                    parseInstant(Json.string(item, HistoryFields.STARTED_TIME)),
                                    parseInstant(Json.string(item, HistoryFields.HEARTBEAT_AT)),
                                    item.get(HistoryFields.HEARTBEAT_DETAILS),
                                    item.get(HistoryFields.LAST_FAILURE),
                                    parseUuid(Json.string(item, HistoryFields.MATCHING_TASK_ID)),
                                    Json.string(item, HistoryFields.QUEUE_NAME),
                                    Json.string(item, HistoryFields.PARTITION_KEY),
                                    parseInstant(Json.string(item, HistoryFields.NEXT_ATTEMPT_AT)),
                                    Json.boolValue(item, HistoryFields.CANCEL_REQUESTED, false)));
                }
            }
        }
    }

    private static UUID parseUuid(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static Instant parseInstant(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(value);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String instantText(Instant value) {
        return value == null ? null : value.toString();
    }

    record OpenWorkflowTask(
            long scheduledEventId,
            int attempt,
            String taskQueue,
            boolean started,
            long startedEventId,
            Instant startedTime,
            long previousStartedEventId,
            boolean sticky,
            String stickyQueueName,
            long stickyTimeoutMs,
            UUID matchingTaskId,
            String queueName,
            String partitionKey) {
    }

    record PendingActivity(
            String activityId,
            String activityType,
            String taskQueue,
            long scheduledEventId,
            int attempt,
            boolean started,
            long startedEventId,
            Object input,
            long scheduleToStartTimeoutMs,
            long startToCloseTimeoutMs,
            long scheduleToCloseTimeoutMs,
            long heartbeatTimeoutMs,
            String retryPolicyJson,
            String idempotencyKey,
            Instant scheduledTime,
            Instant startedTime,
            Instant heartbeatAt,
            Object heartbeatDetails,
            Object lastFailure,
            UUID matchingTaskId,
            String queueName,
            String partitionKey,
            Instant retryAt,
            boolean cancelRequested) {

        PendingActivity withStart(
                int newAttempt,
                long newStartedEventId,
                Instant newStartedTime,
                UUID newMatchingTaskId,
                String newQueueName,
                String newPartitionKey,
                Object newLastFailure,
                Object newHeartbeatDetails) {
            return new PendingActivity(
                    activityId,
                    activityType,
                    taskQueue,
                    scheduledEventId,
                    newAttempt,
                    true,
                    newStartedEventId,
                    input,
                    scheduleToStartTimeoutMs,
                    startToCloseTimeoutMs,
                    scheduleToCloseTimeoutMs,
                    heartbeatTimeoutMs,
                    retryPolicyJson,
                    idempotencyKey,
                    scheduledTime,
                    newStartedTime,
                    newStartedTime,
                    newHeartbeatDetails,
                    newLastFailure,
                    newMatchingTaskId,
                    newQueueName,
                    newPartitionKey,
                    null,
                    cancelRequested);
        }

        PendingActivity withHeartbeat(Instant now, Object details) {
            return new PendingActivity(
                    activityId,
                    activityType,
                    taskQueue,
                    scheduledEventId,
                    attempt,
                    started,
                    startedEventId,
                    input,
                    scheduleToStartTimeoutMs,
                    startToCloseTimeoutMs,
                    scheduleToCloseTimeoutMs,
                    heartbeatTimeoutMs,
                    retryPolicyJson,
                    idempotencyKey,
                    scheduledTime,
                    startedTime,
                    now,
                    details,
                    lastFailure,
                    matchingTaskId,
                    queueName,
                    partitionKey,
                    retryAt,
                    cancelRequested);
        }

        PendingActivity withCancelRequested() {
            return new PendingActivity(
                    activityId,
                    activityType,
                    taskQueue,
                    scheduledEventId,
                    attempt,
                    started,
                    startedEventId,
                    input,
                    scheduleToStartTimeoutMs,
                    startToCloseTimeoutMs,
                    scheduleToCloseTimeoutMs,
                    heartbeatTimeoutMs,
                    retryPolicyJson,
                    idempotencyKey,
                    scheduledTime,
                    startedTime,
                    heartbeatAt,
                    heartbeatDetails,
                    lastFailure,
                    matchingTaskId,
                    queueName,
                    partitionKey,
                    retryAt,
                    true);
        }

        PendingActivity withRetryWait(
                int newAttempt,
                Instant nextAttemptAt,
                Object newLastFailure,
                Object newHeartbeatDetails) {
            return new PendingActivity(
                    activityId,
                    activityType,
                    taskQueue,
                    scheduledEventId,
                    newAttempt,
                    false,
                    0,
                    input,
                    scheduleToStartTimeoutMs,
                    startToCloseTimeoutMs,
                    scheduleToCloseTimeoutMs,
                    heartbeatTimeoutMs,
                    retryPolicyJson,
                    idempotencyKey,
                    scheduledTime,
                    null,
                    null,
                    newHeartbeatDetails,
                    newLastFailure,
                    null,
                    null,
                    null,
                    nextAttemptAt,
                    cancelRequested);
        }
    }

    record PendingTimer(
            String timerId,
            long startedEventId,
            Instant fireAt,
            long timeoutMs,
            String identity) {
    }

    record PendingChild(
            long initiatedEventId,
            String childWorkflowId,
            String workflowType,
            String taskQueue,
            String parentClosePolicy,
            boolean started,
            UUID runId) {
    }

    record UpdateRecord(
            String updateId,
            String name,
            Object input,
            String requestId,
            String status,
            Object result,
            Object failure,
            long acceptedEventId,
            long completedEventId,
            long rejectedEventId) {
    }
}
