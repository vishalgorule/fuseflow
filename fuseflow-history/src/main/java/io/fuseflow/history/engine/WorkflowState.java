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

/**
 * Mutable workflow state rebuilt from the latest snapshot plus later history events. Only the state
 * needed in M2 is kept: the open workflow task and pending activities.
 */
final class WorkflowState {

    private OpenWorkflowTask openWorkflowTask;
    private final Map<String, PendingActivity> pendingActivities = new LinkedHashMap<>();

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

    PendingActivity findByScheduledEventId(long scheduledEventId) {
        for (PendingActivity activity : pendingActivities.values()) {
            if (activity.scheduledEventId() == scheduledEventId) {
                return activity;
            }
        }
        return null;
    }

    Set<String> pendingActivityIds() {
        return Set.copyOf(pendingActivities.keySet());
    }

    List<PendingActivity> pendingActivities() {
        return List.copyOf(pendingActivities.values());
    }

    void clear() {
        openWorkflowTask = null;
        pendingActivities.clear();
    }

    void apply(HistoryEvent event) {
        Map<String, Object> data = Json.readMap(event.dataJson());
        switch (event.eventType()) {
            case EventTypes.WORKFLOW_TASK_SCHEDULED -> {
                String queue = Json.string(data, HistoryFields.TASK_QUEUE);
                int attempt = Json.intValue(data, HistoryFields.ATTEMPT, 1);
                openWorkflowTask =
                        new OpenWorkflowTask(event.eventId(), attempt, queue, false, 0, null);
            }
            case EventTypes.WORKFLOW_TASK_STARTED -> {
                if (openWorkflowTask != null) {
                    int attempt =
                            Json.intValue(
                                    data, HistoryFields.ATTEMPT, openWorkflowTask.attempt());
                    openWorkflowTask =
                            new OpenWorkflowTask(
                                    openWorkflowTask.scheduledEventId(),
                                    attempt,
                                    openWorkflowTask.taskQueue(),
                                    true,
                                    event.eventId(),
                                    event.eventTime());
                }
            }
            case EventTypes.WORKFLOW_TASK_COMPLETED,
                 EventTypes.WORKFLOW_TASK_FAILED,
                 EventTypes.WORKFLOW_TASK_TIMED_OUT -> openWorkflowTask = null;
            case EventTypes.ACTIVITY_TASK_SCHEDULED -> {
                String activityId = Json.requiredString(data, HistoryFields.ACTIVITY_ID);
                pendingActivities.put(
                        activityId,
                        new PendingActivity(
                                activityId,
                                Json.string(data, HistoryFields.ACTIVITY_TYPE),
                                Json.string(data, HistoryFields.TASK_QUEUE),
                                event.eventId(),
                                0,
                                false,
                                0));
            }
            case EventTypes.ACTIVITY_TASK_STARTED -> {
                PendingActivity activity =
                        findByScheduledEventId(
                                Json.longValue(data, HistoryFields.SCHEDULED_EVENT_ID, 0));
                if (activity != null) {
                    pendingActivities.put(
                            activity.activityId(),
                            new PendingActivity(
                                    activity.activityId(),
                                    activity.activityType(),
                                    activity.taskQueue(),
                                    activity.scheduledEventId(),
                                    Json.intValue(
                                            data, HistoryFields.ATTEMPT, activity.attempt()),
                                    true,
                                    event.eventId()));
                }
            }
            case EventTypes.ACTIVITY_TASK_COMPLETED,
                 EventTypes.ACTIVITY_TASK_FAILED,
                 EventTypes.ACTIVITY_TASK_CANCELED,
                 EventTypes.ACTIVITY_TASK_TIMED_OUT -> {
                PendingActivity activity =
                        findByScheduledEventId(
                                Json.longValue(data, HistoryFields.SCHEDULED_EVENT_ID, 0));
                if (activity != null) {
                    pendingActivities.remove(activity.activityId());
                }
            }
            default -> {
                // Other events do not change the M2 state.
            }
        }
    }

    String toSnapshotJson() {
        Map<String, Object> state = new LinkedHashMap<>();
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
            activities.add(item);
        }
        state.put(HistoryFields.PENDING_ACTIVITIES, activities);
        return Json.write(state);
    }

    @SuppressWarnings("unchecked")
    private void applySnapshot(String json) {
        Map<String, Object> state = Json.readMap(json);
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
                            startedTime == null ? null : Instant.parse(startedTime));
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
                                    Json.longValue(item, HistoryFields.STARTED_EVENT_ID, 0)));
                }
            }
        }
    }

    record OpenWorkflowTask(
            long scheduledEventId,
            int attempt,
            String taskQueue,
            boolean started,
            long startedEventId,
            Instant startedTime) {
    }

    record PendingActivity(
            String activityId,
            String activityType,
            String taskQueue,
            long scheduledEventId,
            int attempt,
            boolean started,
            long startedEventId) {
    }
}
