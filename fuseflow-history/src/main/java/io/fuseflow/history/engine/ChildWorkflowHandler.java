package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.persistence.spi.model.CurrentExecution;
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
import java.util.UUID;

/**
 * Child workflow start, parent notification, and parent close policies.
 */
final class ChildWorkflowHandler {

    private final HistorySupport support;

    ChildWorkflowHandler(HistorySupport support) {
        this.support = support;
    }

    void handleStartChildTask(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        int parentShard = support.shardIdFor(task.namespaceId(), task.workflowId());
        long parentRange = support.ensureOwned(parentShard);
        LoadedExecution parentLoaded =
                support.load(parentShard, task.namespaceId(), task.workflowId(), task.runId());
        ExecutionRecord parent = parentLoaded.execution();
        if (parent.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState parentState = parentLoaded.state();
        long initiatedEventId = Json.longValue(payload, HistoryFields.INITIATED_EVENT_ID, 0);
        WorkflowState.PendingChild child =
                parentState.findChildByInitiatedEventId(initiatedEventId);
        if (child == null) {
            return;
        }
        String childWorkflowId = Json.requiredString(payload, HistoryFields.CHILD_WORKFLOW_ID);
        String workflowType = Json.requiredString(payload, HistoryFields.WORKFLOW_TYPE);
        String taskQueue = Json.requiredString(payload, HistoryFields.TASK_QUEUE);
        String parentClosePolicy =
                Json.string(payload, HistoryFields.PARENT_CLOSE_POLICY) == null
                        ? EventTypes.PARENT_CLOSE_TERMINATE
                        : Json.string(payload, HistoryFields.PARENT_CLOSE_POLICY);
        String rootWorkflowId = Json.string(payload, "rootWorkflowId");
        if (rootWorkflowId == null) {
            rootWorkflowId =
                    parent.rootWorkflowId() == null
                            ? parent.workflowId()
                            : parent.rootWorkflowId();
        }
        StartWorkflowRequest childRequest =
                StartWorkflowRequest.builder()
                        .namespaceId(task.namespaceId())
                        .workflowId(childWorkflowId)
                        .workflowType(workflowType)
                        .taskQueue(taskQueue)
                        .input(payload.get(HistoryFields.INPUT))
                        .workflowRunTimeoutMs(
                                Json.longValue(payload, HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, 0))
                        .workflowTaskTimeoutMs(
                                Json.longValue(
                                        payload,
                                        HistoryFields.WORKFLOW_TASK_TIMEOUT_MS,
                                        HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS))
                        .requestId("child:" + parent.runId() + ":" + initiatedEventId)
                        .memo(toObjectMap(payload.get(HistoryFields.MEMO)))
                        .searchAttributes(
                                toObjectMap(payload.get(HistoryFields.SEARCH_ATTRIBUTES)))
                        .identity(Json.string(payload, HistoryFields.IDENTITY))
                        .parentWorkflowId(parent.workflowId())
                        .parentRunId(parent.runId())
                        .parentInitiatedEventId(initiatedEventId)
                        .parentClosePolicy(parentClosePolicy)
                        .rootWorkflowId(rootWorkflowId)
                        .build();
        Instant now = support.now();
        try {
            StartWorkflowResult started =
                    new WorkflowStarter(support.metadataStore(), support).start(childRequest);
            appendChildStarted(
                    parentShard,
                    parentRange,
                    task.namespaceId(),
                    task.workflowId(),
                    task.runId(),
                    initiatedEventId,
                    childWorkflowId,
                    workflowType,
                    started.runId(),
                    now);
        } catch (HistoryException e) {
            if (e.code() == Code.ALREADY_EXISTS
                    || e.code() == Code.INVALID_ARGUMENT
                    || e.code() == Code.NOT_FOUND
                    || e.code() == Code.FAILED_PRECONDITION) {
                appendChildStartFailed(
                        parentShard,
                        parentRange,
                        task.namespaceId(),
                        task.workflowId(),
                        task.runId(),
                        initiatedEventId,
                        childWorkflowId,
                        workflowType,
                        e.code().name(),
                        e.getMessage(),
                        now);
            } else {
                throw new RuntimeException("Retryable child start failure", e);
            }
        }
    }

    private void appendChildStarted(
            int parentShard,
            long parentRange,
            UUID namespaceId,
            String parentWorkflowId,
            UUID parentRunId,
            long initiatedEventId,
            String childWorkflowId,
            String workflowType,
            UUID childRunId,
            Instant now) {
        LoadedExecution loaded =
                support.load(parentShard, namespaceId, parentWorkflowId, parentRunId);
        ExecutionRecord parent = loaded.execution();
        if (parent.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        if (state.findChildByInitiatedEventId(initiatedEventId) == null) {
            return;
        }
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.INITIATED_EVENT_ID, initiatedEventId);
        data.put(HistoryFields.NAMESPACE_ID, namespaceId.toString());
        data.put(HistoryFields.WORKFLOW_ID, childWorkflowId);
        data.put(HistoryFields.RUN_ID, childRunId.toString());
        data.put(HistoryFields.WORKFLOW_TYPE, workflowType);
        HistoryEvent event =
                new HistoryEvent(
                        parent.nextEventId(),
                        now,
                        EventTypes.CHILD_WORKFLOW_EXECUTION_STARTED,
                        Json.write(data));
        events.add(event);
        state.apply(event);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                parentShard, parent, state, events, now));
        tasks.add(HistorySupport.replicationTask(parent, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        support.apply(
                support.updateBuilder(parentShard, parentRange, parent)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build());
    }

    private void appendChildStartFailed(
            int parentShard,
            long parentRange,
            UUID namespaceId,
            String parentWorkflowId,
            UUID parentRunId,
            long initiatedEventId,
            String childWorkflowId,
            String workflowType,
            String cause,
            String message,
            Instant now) {
        LoadedExecution loaded =
                support.load(parentShard, namespaceId, parentWorkflowId, parentRunId);
        ExecutionRecord parent = loaded.execution();
        if (parent.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.INITIATED_EVENT_ID, initiatedEventId);
        data.put(HistoryFields.WORKFLOW_ID, childWorkflowId);
        data.put(HistoryFields.WORKFLOW_TYPE, workflowType);
        data.put(HistoryFields.CAUSE, cause);
        data.put(HistoryFields.FAILURE, Map.of("errorType", cause, "message", message == null ? "" : message));
        HistoryEvent event =
                new HistoryEvent(
                        parent.nextEventId(),
                        now,
                        EventTypes.START_CHILD_WORKFLOW_EXECUTION_FAILED,
                        Json.write(data));
        events.add(event);
        state.apply(event);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                parentShard, parent, state, events, now));
        tasks.add(HistorySupport.replicationTask(parent, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        support.apply(
                support.updateBuilder(parentShard, parentRange, parent)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build());
    }

    void handleNotifyParentTask(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        String parentWorkflowId = Json.string(payload, HistoryFields.PARENT_WORKFLOW_ID);
        String parentRunIdText = Json.string(payload, HistoryFields.PARENT_RUN_ID);
        if (parentWorkflowId == null || parentRunIdText == null) {
            return;
        }
        UUID namespaceId = task.namespaceId();
        int parentShard = support.shardIdFor(namespaceId, parentWorkflowId);
        long parentRange = support.ensureOwned(parentShard);
        UUID parentRunId = UUID.fromString(parentRunIdText);
        LoadedExecution loaded;
        try {
            loaded = support.load(parentShard, namespaceId, parentWorkflowId, parentRunId);
        } catch (HistoryException e) {
            if (e.code() == Code.NOT_FOUND) {
                return;
            }
            throw e;
        }
        ExecutionRecord parent = loaded.execution();
        if (parent.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        long initiatedEventId =
                Json.longValue(payload, HistoryFields.PARENT_INITIATED_EVENT_ID, 0);
        if (state.findChildByInitiatedEventId(initiatedEventId) == null) {
            return;
        }
        String status = Json.string(payload, HistoryFields.CHILD_STATUS);
        String eventType = switch (status == null ? "" : status) {
            case EventTypes.PARENT_EVENT_COMPLETED -> EventTypes.CHILD_WORKFLOW_EXECUTION_COMPLETED;
            case EventTypes.PARENT_EVENT_FAILED -> EventTypes.CHILD_WORKFLOW_EXECUTION_FAILED;
            case EventTypes.PARENT_EVENT_CANCELED -> EventTypes.CHILD_WORKFLOW_EXECUTION_CANCELED;
            case EventTypes.PARENT_EVENT_TIMED_OUT -> EventTypes.CHILD_WORKFLOW_EXECUTION_TIMED_OUT;
            case EventTypes.PARENT_EVENT_TERMINATED -> EventTypes.CHILD_WORKFLOW_EXECUTION_TERMINATED;
            default -> EventTypes.CHILD_WORKFLOW_EXECUTION_FAILED;
        };
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.INITIATED_EVENT_ID, initiatedEventId);
        data.put(HistoryFields.NAMESPACE_ID, namespaceId.toString());
        data.put(HistoryFields.WORKFLOW_ID, Json.string(payload, HistoryFields.CHILD_WORKFLOW_ID));
        data.put(HistoryFields.RUN_ID, Json.string(payload, HistoryFields.RUN_ID));
        data.put(HistoryFields.WORKFLOW_TYPE, Json.string(payload, HistoryFields.WORKFLOW_TYPE));
        if (payload.containsKey(HistoryFields.RESULT)) {
            data.put(HistoryFields.RESULT, payload.get(HistoryFields.RESULT));
        }
        if (payload.containsKey(HistoryFields.FAILURE)) {
            data.put(HistoryFields.FAILURE, payload.get(HistoryFields.FAILURE));
        }
        if (payload.containsKey(HistoryFields.DETAILS)) {
            data.put(HistoryFields.DETAILS, payload.get(HistoryFields.DETAILS));
        }
        HistoryEvent event =
                new HistoryEvent(parent.nextEventId(), now, eventType, Json.write(data));
        events.add(event);
        state.apply(event);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(
                                parentShard, parent, state, events, now));
        tasks.add(HistorySupport.replicationTask(parent, events, now));
        long lastEventId = HistorySupport.lastEventId(events);
        support.apply(
                support.updateBuilder(parentShard, parentRange, parent)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build());
    }

    void handleParentCloseTask(ShardTask task) {
        Map<String, Object> payload = Json.readMap(task.payloadJson());
        String policy = Json.string(payload, HistoryFields.PARENT_CLOSE_POLICY);
        if (policy == null || EventTypes.PARENT_CLOSE_ABANDON.equalsIgnoreCase(policy)) {
            return;
        }
        String childWorkflowId = Json.string(payload, HistoryFields.CHILD_WORKFLOW_ID);
        if (childWorkflowId == null) {
            return;
        }
        UUID namespaceId = task.namespaceId();
        int childShard = support.shardIdFor(namespaceId, childWorkflowId);
        long childRange = support.ensureOwned(childShard);
        UUID childRunId = parseUuid(Json.string(payload, HistoryFields.RUN_ID));
        if (childRunId == null) {
            CurrentExecution current =
                    support.executionStore()
                            .getCurrentExecution(childShard, namespaceId, childWorkflowId);
            if (current == null) {
                return;
            }
            childRunId = current.runId();
        }
        LoadedExecution loaded;
        try {
            loaded = support.load(childShard, namespaceId, childWorkflowId, childRunId);
        } catch (HistoryException e) {
            if (e.code() == Code.NOT_FOUND) {
                return;
            }
            throw e;
        }
        ExecutionRecord child = loaded.execution();
        if (child.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        Instant now = support.now();
        if (EventTypes.PARENT_CLOSE_REQUEST_CANCEL.equalsIgnoreCase(policy)) {
            if (state.cancelRequested()) {
                return;
            }
            List<HistoryEvent> events = new ArrayList<>();
            Map<String, Object> data = new LinkedHashMap<>();
            data.put(HistoryFields.CAUSE, "Parent close policy REQUEST_CANCEL");
            data.put(HistoryFields.IDENTITY, "history");
            HistoryEvent event =
                    new HistoryEvent(
                            child.nextEventId(),
                            now,
                            EventTypes.WORKFLOW_EXECUTION_CANCEL_REQUESTED,
                            Json.write(data));
            events.add(event);
            state.apply(event);
            List<ShardTask> tasks =
                    new ArrayList<>(
                            WorkflowTaskScheduler.scheduleIfAbsent(
                                    childShard, child, state, events, now));
            tasks.add(HistorySupport.replicationTask(child, events, now));
            long lastEventId = HistorySupport.lastEventId(events);
            support.apply(
                    support.updateBuilder(childShard, childRange, child)
                            .events(events)
                            .tasks(tasks)
                            .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                            .build());
            return;
        }
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.REASON, "Parent close policy TERMINATE");
        data.put(HistoryFields.DETAILS, null);
        data.put(HistoryFields.IDENTITY, "history");
        HistoryEvent event =
                new HistoryEvent(
                        child.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_EXECUTION_TERMINATED,
                        Json.write(data));
        events.add(event);
        long lastEventId = event.eventId();
        List<ShardTask> tasks =
                new ArrayList<>(
                        ClosingTasks.forClose(
                                child,
                                state,
                                now,
                                EventTypes.PARENT_EVENT_TERMINATED,
                                null,
                                Map.of("reason", "Parent close policy TERMINATE"),
                                null,
                                lastEventId,
                                false,
                                support.retentionMillis(child)));
        tasks.add(HistorySupport.replicationTask(child, events, now));
        state.clear();
        support.apply(
                support.updateBuilder(childShard, childRange, child)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .closeStatus(WorkflowStatus.TERMINATED)
                        .closeTime(now)
                        .retentionDays(support.retentionDaysFor(child))
                        .build());
    }

    private static Map<String, Object> toObjectMap(Object value) {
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
}
