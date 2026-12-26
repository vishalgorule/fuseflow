package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.UpdateWorkflowResult;
import io.fuseflow.history.model.WorkflowCommand;
import io.fuseflow.history.visibility.SearchAttributes;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Validates workflow commands and applies them to history events and transfer/timer tasks.
 */
final class WorkflowCommandProcessor {

    static final int MAX_COMMANDS = 1_000;

    private WorkflowCommandProcessor() {
    }

    static final class ApplyResult {
        private WorkflowStatus closeStatus;
        private String searchAttributesJson;
        private Map<String, Object> continueAsNew;
        private final Map<String, UpdateWorkflowResult> updateOutcomes = new LinkedHashMap<>();

        WorkflowStatus closeStatus() {
            return closeStatus;
        }

        String searchAttributesJson() {
            return searchAttributesJson;
        }

        Map<String, Object> continueAsNew() {
            return continueAsNew;
        }

        Map<String, UpdateWorkflowResult> updateOutcomes() {
            return updateOutcomes;
        }
    }

    static void validate(List<WorkflowCommand> commands) {
        if (commands.size() > MAX_COMMANDS) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Too many commands: " + commands.size());
        }
        Set<String> activityIds = new HashSet<>();
        Set<String> timerIds = new HashSet<>();
        for (int i = 0; i < commands.size(); i++) {
            WorkflowCommand command = commands.get(i);
            if (command == null || command.commandType() == null) {
                throw new HistoryException(Code.INVALID_ARGUMENT, "Command type is required");
            }
            if (!WorkflowCommands.KNOWN.contains(command.commandType())) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Unsupported command: " + command.commandType());
            }
            boolean terminal = WorkflowCommands.TERMINAL.contains(command.commandType());
            if (terminal && i != commands.size() - 1) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT,
                        "Terminal command must be last: " + command.commandType());
            }
            validateAttributes(command, activityIds, timerIds);
        }
    }

    private static void validateAttributes(
            WorkflowCommand command, Set<String> activityIds, Set<String> timerIds) {
        Map<String, Object> attributes = command.attributes();
        switch (command.commandType()) {
            case WorkflowCommands.SCHEDULE_ACTIVITY_TASK -> {
                String activityId =
                        Json.requiredString(attributes, HistoryFields.ACTIVITY_ID).trim();
                if (activityId.isEmpty()) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Missing required field: activityId");
                }
                Json.requiredString(attributes, HistoryFields.ACTIVITY_TYPE);
                requireNonNegativeTimeout(attributes, HistoryFields.START_TO_CLOSE_TIMEOUT_MS);
                requireNonNegativeTimeout(attributes, HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS);
                requireNonNegativeTimeout(attributes, HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS);
                requireNonNegativeTimeout(attributes, HistoryFields.HEARTBEAT_TIMEOUT_MS);
                if (!activityIds.add(activityId)) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT,
                            "Duplicate activity id in decision: " + activityId);
                }
            }
            case WorkflowCommands.REQUEST_CANCEL_ACTIVITY_TASK -> {
                long scheduledEventId =
                        Json.longValue(attributes, HistoryFields.SCHEDULED_EVENT_ID, 0);
                if (scheduledEventId <= 0) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Missing required field: scheduledEventId");
                }
            }
            case WorkflowCommands.START_TIMER -> {
                String timerId = Json.requiredString(attributes, HistoryFields.TIMER_ID).trim();
                if (timerId.isEmpty()) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Missing required field: timerId");
                }
                if (!timerIds.add(timerId)) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Duplicate timer id in decision: " + timerId);
                }
                long timeout =
                        Json.longValue(attributes, HistoryFields.START_TO_FIRE_TIMEOUT_MS, 0);
                if (timeout <= 0) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT,
                            HistoryFields.START_TO_FIRE_TIMEOUT_MS + " must be positive");
                }
            }
            case WorkflowCommands.CANCEL_TIMER -> {
                Json.requiredString(attributes, HistoryFields.TIMER_ID);
            }
            case WorkflowCommands.START_CHILD_WORKFLOW_EXECUTION -> {
                Json.requiredString(attributes, HistoryFields.CHILD_WORKFLOW_ID);
                Json.requiredString(attributes, HistoryFields.WORKFLOW_TYPE);
                String policy = parentClosePolicy(attributes);
                if (!policy.equals(EventTypes.PARENT_CLOSE_TERMINATE)
                        && !policy.equals(EventTypes.PARENT_CLOSE_REQUEST_CANCEL)
                        && !policy.equals(EventTypes.PARENT_CLOSE_ABANDON)) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Unknown parent close policy: " + policy);
                }
                requireNonNegativeTimeout(attributes, HistoryFields.WORKFLOW_RUN_TIMEOUT_MS);
                requireNonNegativeTimeout(attributes, HistoryFields.WORKFLOW_TASK_TIMEOUT_MS);
            }
            case WorkflowCommands.CONTINUE_AS_NEW_WORKFLOW_EXECUTION -> {
                requireNonNegativeTimeout(attributes, HistoryFields.WORKFLOW_RUN_TIMEOUT_MS);
                requireNonNegativeTimeout(attributes, HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS);
                requireNonNegativeTimeout(attributes, HistoryFields.WORKFLOW_TASK_TIMEOUT_MS);
            }
            case WorkflowCommands.UPSERT_WORKFLOW_SEARCH_ATTRIBUTES -> {
                Object attrs = attributes.get(HistoryFields.SEARCH_ATTRIBUTES);
                if (!(attrs instanceof Map<?, ?>) || ((Map<?, ?>) attrs).isEmpty()) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Missing required field: searchAttributes");
                }
            }
            case WorkflowCommands.ACCEPT_WORKFLOW_UPDATE,
                 WorkflowCommands.COMPLETE_WORKFLOW_UPDATE -> {
                Json.requiredString(attributes, HistoryFields.UPDATE_ID);
            }
            case WorkflowCommands.REJECT_WORKFLOW_UPDATE -> {
                Json.requiredString(attributes, HistoryFields.UPDATE_ID);
            }
            case WorkflowCommands.RECORD_MARKER -> {
                Json.requiredString(attributes, HistoryFields.MARKER_NAME);
            }
            case WorkflowCommands.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION -> {
                Json.requiredString(attributes, HistoryFields.WORKFLOW_ID);
                Json.requiredString(attributes, HistoryFields.SIGNAL_NAME);
            }
            case WorkflowCommands.REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION -> {
                Json.requiredString(attributes, HistoryFields.WORKFLOW_ID);
            }
            case WorkflowCommands.FAIL_WORKFLOW_EXECUTION -> {
                if (attributes.get(HistoryFields.FAILURE) == null) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "Missing required field: failure");
                }
            }
            default -> {
                // Complete and cancel workflow commands carry optional data.
            }
        }
    }

    private static String parentClosePolicy(Map<String, Object> attributes) {
        String policy = Json.string(attributes, HistoryFields.PARENT_CLOSE_POLICY);
        if (policy == null || policy.isBlank()) {
            return EventTypes.PARENT_CLOSE_TERMINATE;
        }
        return policy.trim().toUpperCase();
    }

    private static void requireNonNegativeTimeout(
            Map<String, Object> attributes, String field) {
        if (!attributes.containsKey(field)) {
            return;
        }
        long value = Json.longValue(attributes, field, 0);
        if (value < 0) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, field + " must not be negative");
        }
    }

    static WorkflowStatus apply(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            List<HistoryEvent> events,
            List<ShardTask> tasks,
            List<WorkflowCommand> commands) {
        return apply(null, token, execution, state, shardId, now, events, tasks, commands)
                .closeStatus();
    }

    static ApplyResult apply(
            HistorySupport support,
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            List<HistoryEvent> events,
            List<ShardTask> tasks,
            List<WorkflowCommand> commands) {
        ApplyResult result = new ApplyResult();
        Set<String> activityIds = new HashSet<>(state.pendingActivityIds());
        for (WorkflowCommand command : commands) {
            Map<String, Object> attributes = command.attributes();
            switch (command.commandType()) {
                case WorkflowCommands.SCHEDULE_ACTIVITY_TASK -> applyScheduleActivity(
                        token,
                        execution,
                        state,
                        shardId,
                        now,
                        attributes,
                        activityIds,
                        events,
                        tasks);
                case WorkflowCommands.REQUEST_CANCEL_ACTIVITY_TASK -> applyCancelActivity(
                        token, execution, state, now, attributes, events);
                case WorkflowCommands.START_TIMER -> applyStartTimer(
                        token, execution, state, shardId, now, attributes, events, tasks);
                case WorkflowCommands.CANCEL_TIMER -> applyCancelTimer(
                        token, execution, state, now, attributes, events);
                case WorkflowCommands.START_CHILD_WORKFLOW_EXECUTION -> applyStartChild(
                        token, execution, state, shardId, now, attributes, events, tasks);
                case WorkflowCommands.CONTINUE_AS_NEW_WORKFLOW_EXECUTION -> {
                    result.continueAsNew =
                            applyContinueAsNew(
                                    token, execution, state, now, attributes, events);
                    result.closeStatus = WorkflowStatus.CONTINUED_AS_NEW;
                }
                case WorkflowCommands.UPSERT_WORKFLOW_SEARCH_ATTRIBUTES -> {
                    result.searchAttributesJson =
                            applyUpsertSearchAttributes(
                                    support,
                                    token,
                                    execution,
                                    state,
                                    shardId,
                                    now,
                                    attributes,
                                    events,
                                    tasks);
                }
                case WorkflowCommands.ACCEPT_WORKFLOW_UPDATE -> applyAcceptUpdate(
                        token, execution, state, now, attributes, events, result);
                case WorkflowCommands.COMPLETE_WORKFLOW_UPDATE -> applyCompleteUpdate(
                        token, execution, state, now, attributes, events, result);
                case WorkflowCommands.REJECT_WORKFLOW_UPDATE -> applyRejectUpdate(
                        token, execution, state, now, attributes, events, result);
                case WorkflowCommands.RECORD_MARKER -> applyRecordMarker(
                        token, now, attributes, events);
                case WorkflowCommands.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION -> applyExternalSignal(
                        token, execution, state, shardId, now, attributes, events, tasks);
                case WorkflowCommands.REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION ->
                        applyExternalCancel(
                                token, execution, state, shardId, now, attributes, events, tasks);
                case WorkflowCommands.COMPLETE_WORKFLOW_EXECUTION -> result.closeStatus =
                        appendClosed(
                                events,
                                now,
                                EventTypes.WORKFLOW_EXECUTION_COMPLETED,
                                HistoryFields.RESULT,
                                attributes.get(HistoryFields.RESULT),
                                WorkflowStatus.COMPLETED);
                case WorkflowCommands.FAIL_WORKFLOW_EXECUTION -> result.closeStatus =
                        appendClosed(
                                events,
                                now,
                                EventTypes.WORKFLOW_EXECUTION_FAILED,
                                HistoryFields.FAILURE,
                                attributes.get(HistoryFields.FAILURE),
                                WorkflowStatus.FAILED);
                case WorkflowCommands.CANCEL_WORKFLOW_EXECUTION -> result.closeStatus =
                        appendClosed(
                                events,
                                now,
                                EventTypes.WORKFLOW_EXECUTION_CANCELED,
                                HistoryFields.DETAILS,
                                attributes.get(HistoryFields.DETAILS),
                                WorkflowStatus.CANCELED);
                default -> throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Unsupported command: " + command.commandType());
            }
        }
        return result;
    }

    private static long nextEventId(List<HistoryEvent> events) {
        return events.isEmpty() ? 1 : HistorySupport.lastEventId(events) + 1;
    }

    private static void appendEvent(
            List<HistoryEvent> events, WorkflowState state, Instant now, String type, Map<String, Object> data) {
        HistoryEvent event = new HistoryEvent(nextEventId(events), now, type, Json.write(data));
        events.add(event);
        state.apply(event);
    }

    private static WorkflowStatus appendClosed(
            List<HistoryEvent> events,
            Instant now,
            String eventType,
            String field,
            Object value,
            WorkflowStatus status) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(field, value);
        events.add(
                new HistoryEvent(
                        nextEventId(events), now, eventType, Json.write(data)));
        return status;
    }

    private static void applyRecordMarker(
            TaskToken token,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.MARKER_NAME, Json.requiredString(attributes, HistoryFields.MARKER_NAME));
        data.put(HistoryFields.MARKER_DETAILS, attributes.get(HistoryFields.MARKER_DETAILS));
        events.add(
                new HistoryEvent(
                        nextEventId(events), now, EventTypes.MARKER_RECORDED, Json.write(data)));
    }

    private static void applyExternalSignal(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            List<ShardTask> tasks) {
        String targetWorkflowId = Json.requiredString(attributes, HistoryFields.WORKFLOW_ID);
        String signalName = Json.requiredString(attributes, HistoryFields.SIGNAL_NAME);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.WORKFLOW_ID, targetWorkflowId);
        data.put(HistoryFields.SIGNAL_NAME, signalName);
        data.put(HistoryFields.INPUT, attributes.get(HistoryFields.INPUT));
        long eventId = nextEventId(events);
        events.add(
                new HistoryEvent(
                        eventId,
                        now,
                        EventTypes.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
                        Json.write(data)));
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.NAMESPACE_ID, execution.namespaceId().toString());
        payload.put(HistoryFields.WORKFLOW_ID, targetWorkflowId);
        payload.put(HistoryFields.SIGNAL_NAME, signalName);
        payload.put(HistoryFields.INPUT, attributes.get(HistoryFields.INPUT));
        payload.put(HistoryFields.IDENTITY, "workflow");
        payload.put(
                HistoryFields.REQUEST_ID,
                "extsignal:" + execution.runId() + ":" + eventId);
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_SIGNAL_EXTERNAL)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(now)
                        .payloadJson(Json.write(payload))
                        .createdAt(now)
                        .dedupeKey("extsignal:" + execution.runId() + ":" + eventId)
                        .build());
    }

    private static void applyExternalCancel(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            List<ShardTask> tasks) {
        String targetWorkflowId = Json.requiredString(attributes, HistoryFields.WORKFLOW_ID);
        String cause = Json.string(attributes, HistoryFields.CAUSE);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.WORKFLOW_ID, targetWorkflowId);
        data.put(HistoryFields.CAUSE, cause);
        long eventId = nextEventId(events);
        events.add(
                new HistoryEvent(
                        eventId,
                        now,
                        EventTypes.REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
                        Json.write(data)));
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.NAMESPACE_ID, execution.namespaceId().toString());
        payload.put(HistoryFields.WORKFLOW_ID, targetWorkflowId);
        payload.put(HistoryFields.CAUSE, cause);
        payload.put(HistoryFields.IDENTITY, "workflow");
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_CANCEL_EXTERNAL)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(now)
                        .payloadJson(Json.write(payload))
                        .createdAt(now)
                        .dedupeKey("extcancel:" + execution.runId() + ":" + eventId)
                        .build());
    }

    private static void applyCancelActivity(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events) {
        long scheduledEventId =
                Json.longValue(attributes, HistoryFields.SCHEDULED_EVENT_ID, 0);
        WorkflowState.PendingActivity pending = state.findByScheduledEventId(scheduledEventId);
        if (pending == null) {
            return;
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        data.put(HistoryFields.ACTIVITY_ID, pending.activityId());
        data.put(HistoryFields.CAUSE, Json.string(attributes, HistoryFields.CAUSE));
        appendEvent(events, state, now, EventTypes.ACTIVITY_TASK_CANCEL_REQUESTED, data);
    }

    private static void applyStartTimer(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            List<ShardTask> tasks) {
        String timerId = Json.requiredString(attributes, HistoryFields.TIMER_ID).trim();
        if (state.findTimer(timerId) != null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Timer is already open: " + timerId);
        }
        long timeoutMs = Json.longValue(attributes, HistoryFields.START_TO_FIRE_TIMEOUT_MS, 0);
        if (timeoutMs <= 0) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, HistoryFields.START_TO_FIRE_TIMEOUT_MS + " must be positive");
        }
        Instant fireAt = now.plusMillis(timeoutMs);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.TIMER_ID, timerId);
        data.put(HistoryFields.START_TO_FIRE_TIMEOUT_MS, timeoutMs);
        data.put(HistoryFields.FIRE_AT, fireAt.toString());
        data.put(HistoryFields.IDENTITY, "worker");
        long startedEventId = nextEventId(events);
        appendEvent(events, state, now, EventTypes.TIMER_STARTED, data);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.TIMER_ID, timerId);
        payload.put(HistoryFields.STARTED_EVENT_ID, startedEventId);
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TIMER)
                        .type(EventTypes.SHARD_TASK_TIMER_FIRE)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(fireAt)
                        .payloadJson(Json.write(payload))
                        .createdAt(now)
                        .dedupeKey("timer:wf:" + execution.runId() + ":" + timerId + ":" + startedEventId)
                        .build());
    }

    private static void applyCancelTimer(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events) {
        String timerId = Json.requiredString(attributes, HistoryFields.TIMER_ID).trim();
        WorkflowState.PendingTimer timer = state.findTimer(timerId);
        if (timer == null) {
            return;
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.TIMER_ID, timerId);
        data.put(HistoryFields.STARTED_EVENT_ID, timer.startedEventId());
        data.put(HistoryFields.IDENTITY, "worker");
        appendEvent(events, state, now, EventTypes.TIMER_CANCELED, data);
    }

    private static void applyStartChild(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            List<ShardTask> tasks) {
        String childWorkflowId =
                Json.requiredString(attributes, HistoryFields.CHILD_WORKFLOW_ID).trim();
        String workflowType = Json.requiredString(attributes, HistoryFields.WORKFLOW_TYPE);
        String taskQueue = Json.string(attributes, HistoryFields.TASK_QUEUE);
        if (taskQueue == null || taskQueue.isBlank()) {
            taskQueue = execution.taskQueue();
        }
        String parentClosePolicy = parentClosePolicy(attributes);
        Object input = attributes.get(HistoryFields.INPUT);
        long runTimeout = Math.max(0, Json.longValue(attributes, HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, 0));
        long taskTimeout =
                Json.longValue(
                        attributes,
                        HistoryFields.WORKFLOW_TASK_TIMEOUT_MS,
                        HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS);
        if (taskTimeout <= 0) {
            taskTimeout = HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS;
        }
        Object memo = attributes.get(HistoryFields.MEMO);
        Object searchAttributes = attributes.get(HistoryFields.SEARCH_ATTRIBUTES);

        long initiatedEventId = nextEventId(events);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.CHILD_WORKFLOW_ID, childWorkflowId);
        data.put(HistoryFields.WORKFLOW_TYPE, workflowType);
        data.put(HistoryFields.TASK_QUEUE, taskQueue);
        data.put(HistoryFields.INPUT, input);
        data.put(HistoryFields.PARENT_CLOSE_POLICY, parentClosePolicy);
        data.put(HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, runTimeout);
        data.put(HistoryFields.WORKFLOW_TASK_TIMEOUT_MS, taskTimeout);
        data.put(HistoryFields.MEMO, memo);
        data.put(HistoryFields.SEARCH_ATTRIBUTES, searchAttributes);
        data.put(HistoryFields.IDENTITY, "worker");
        appendEvent(events, state, now, EventTypes.START_CHILD_WORKFLOW_EXECUTION_INITIATED, data);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.NAMESPACE_ID, execution.namespaceId().toString());
        payload.put(HistoryFields.WORKFLOW_ID, execution.workflowId());
        payload.put(HistoryFields.RUN_ID, execution.runId().toString());
        payload.put(HistoryFields.INITIATED_EVENT_ID, initiatedEventId);
        payload.put(HistoryFields.CHILD_WORKFLOW_ID, childWorkflowId);
        payload.put(HistoryFields.WORKFLOW_TYPE, workflowType);
        payload.put(HistoryFields.TASK_QUEUE, taskQueue);
        payload.put(HistoryFields.INPUT, input);
        payload.put(HistoryFields.PARENT_CLOSE_POLICY, parentClosePolicy);
        payload.put(HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, runTimeout);
        payload.put(HistoryFields.WORKFLOW_TASK_TIMEOUT_MS, taskTimeout);
        payload.put(HistoryFields.MEMO, memo);
        payload.put(HistoryFields.SEARCH_ATTRIBUTES, searchAttributes);
        payload.put(HistoryFields.IDENTITY, "worker");
        payload.put(
                "rootWorkflowId",
                execution.rootWorkflowId() == null
                        ? execution.workflowId()
                        : execution.rootWorkflowId());
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_START_CHILD)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(now)
                        .payloadJson(Json.write(payload))
                        .createdAt(now)
                        .dedupeKey(
                                "transfer:child:"
                                        + execution.runId()
                                        + ":"
                                        + initiatedEventId)
                        .build());
    }

    private static Map<String, Object> applyContinueAsNew(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events) {
        UUID newRunId = UUID.randomUUID();
        String workflowType = Json.string(attributes, HistoryFields.WORKFLOW_TYPE);
        if (workflowType == null || workflowType.isBlank()) {
            workflowType = execution.workflowType();
        }
        String taskQueue = Json.string(attributes, HistoryFields.TASK_QUEUE);
        if (taskQueue == null || taskQueue.isBlank()) {
            taskQueue = execution.taskQueue();
        }
        long executionTimeout =
                Math.max(
                        0,
                        Json.longValue(
                                attributes,
                                HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS,
                                state.workflowExecutionTimeoutMs()));
        long runTimeout =
                Math.max(
                        0,
                        Json.longValue(
                                attributes,
                                HistoryFields.WORKFLOW_RUN_TIMEOUT_MS,
                                state.workflowRunTimeoutMs()));
        long taskTimeout =
                Json.longValue(
                        attributes,
                        HistoryFields.WORKFLOW_TASK_TIMEOUT_MS,
                        HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS);
        if (taskTimeout <= 0) {
            taskTimeout = HistorySupport.DEFAULT_WORKFLOW_TASK_TIMEOUT_MS;
        }
        Object input = attributes.containsKey(HistoryFields.INPUT)
                ? attributes.get(HistoryFields.INPUT)
                : null;
        Object memo = attributes.get(HistoryFields.MEMO);
        Object searchAttributes = attributes.get(HistoryFields.SEARCH_ATTRIBUTES);
        if (searchAttributes == null) {
            searchAttributes = state.searchAttributes();
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.NEW_RUN_ID, newRunId.toString());
        data.put(HistoryFields.WORKFLOW_TYPE, workflowType);
        data.put(HistoryFields.TASK_QUEUE, taskQueue);
        data.put(HistoryFields.INPUT, input);
        data.put(HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS, executionTimeout);
        data.put(HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, runTimeout);
        data.put(HistoryFields.WORKFLOW_TASK_TIMEOUT_MS, taskTimeout);
        data.put(HistoryFields.MEMO, memo);
        data.put(HistoryFields.SEARCH_ATTRIBUTES, searchAttributes);
        data.put(HistoryFields.IDENTITY, "worker");
        appendEvent(events, state, now, EventTypes.WORKFLOW_EXECUTION_CONTINUED_AS_NEW, data);
        return data;
    }

    private static String applyUpsertSearchAttributes(
            HistorySupport support,
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            List<ShardTask> tasks) {
        Object rawValue = attributes.get(HistoryFields.SEARCH_ATTRIBUTES);
        if (!(rawValue instanceof Map<?, ?> rawMap) || rawMap.isEmpty()) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Missing required field: searchAttributes");
        }
        Map<String, Object> raw = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
            if (entry.getKey() != null) {
                raw.put(entry.getKey().toString(), entry.getValue());
            }
        }
        if (support != null) {
            List<SearchAttribute> registered = support.metadataStore().listSearchAttributes();
            SearchAttributes.validateAndConvert(raw, registered);
        }

        Map<String, Object> merged = new LinkedHashMap<>();
        if (execution.searchAttributesJson() != null
                && !execution.searchAttributesJson().isBlank()) {
            merged.putAll(Json.readMap(execution.searchAttributesJson()));
        }
        merged.putAll(raw);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SEARCH_ATTRIBUTES, raw);
        data.put(HistoryFields.IDENTITY, "worker");
        long eventId = nextEventId(events);
        appendEvent(events, state, now, EventTypes.UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, data);
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.VISIBILITY)
                        .type(EventTypes.SHARD_TASK_VISIBILITY_UPSERT)
                        .namespaceId(execution.namespaceId())
                        .workflowId(execution.workflowId())
                        .runId(execution.runId())
                        .visibilityTime(now)
                        .payloadJson("{}")
                        .createdAt(now)
                        .dedupeKey("vis:" + execution.runId() + ":attrs:" + eventId)
                        .build());
        return Json.write(merged);
    }

    private static void applyAcceptUpdate(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            ApplyResult result) {
        String updateId = Json.requiredString(attributes, HistoryFields.UPDATE_ID).trim();
        WorkflowState.UpdateRecord existing = state.findUpdate(updateId);
        if (existing != null && !HistoryFields.UPDATE_REQUESTED.equals(existing.status())) {
            result.updateOutcomes.put(
                    updateId,
                    toUpdateResult(existing.updateId(), existing.status(), existing.result(), existing.failure()));
            return;
        }
        Map<String, Object> data = updateEventData(attributes, existing);
        appendEvent(events, state, now, EventTypes.WORKFLOW_EXECUTION_UPDATE_ACCEPTED, data);
        result.updateOutcomes.put(
                updateId,
                new UpdateWorkflowResult(updateId, HistoryFields.UPDATE_ACCEPTED, null, null));
    }

    private static void applyCompleteUpdate(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            ApplyResult result) {
        String updateId = Json.requiredString(attributes, HistoryFields.UPDATE_ID).trim();
        WorkflowState.UpdateRecord existing = state.findUpdate(updateId);
        if (existing != null && HistoryFields.UPDATE_COMPLETED.equals(existing.status())) {
            result.updateOutcomes.put(
                    updateId,
                    toUpdateResult(updateId, existing.status(), existing.result(), existing.failure()));
            return;
        }
        if (existing != null && HistoryFields.UPDATE_REJECTED.equals(existing.status())) {
            result.updateOutcomes.put(
                    updateId,
                    toUpdateResult(updateId, existing.status(), existing.result(), existing.failure()));
            return;
        }
        if (existing == null || !HistoryFields.UPDATE_ACCEPTED.equals(existing.status())) {
            Map<String, Object> acceptedData = updateEventData(attributes, existing);
            appendEvent(
                    events, state, now, EventTypes.WORKFLOW_EXECUTION_UPDATE_ACCEPTED, acceptedData);
        }
        Object updateResult = attributes.get(HistoryFields.RESULT);
        Object failure = attributes.get(HistoryFields.FAILURE);
        Map<String, Object> completedData = updateEventData(attributes, state.findUpdate(updateId));
        completedData.put(HistoryFields.RESULT, updateResult);
        completedData.put(HistoryFields.FAILURE, failure);
        appendEvent(events, state, now, EventTypes.WORKFLOW_EXECUTION_UPDATE_COMPLETED, completedData);
        result.updateOutcomes.put(
                updateId,
                new UpdateWorkflowResult(updateId, HistoryFields.UPDATE_COMPLETED, updateResult, failure));
    }

    private static void applyRejectUpdate(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            Instant now,
            Map<String, Object> attributes,
            List<HistoryEvent> events,
            ApplyResult result) {
        String updateId = Json.requiredString(attributes, HistoryFields.UPDATE_ID).trim();
        WorkflowState.UpdateRecord existing = state.findUpdate(updateId);
        if (existing != null
                && !HistoryFields.UPDATE_REQUESTED.equals(existing.status())) {
            result.updateOutcomes.put(
                    updateId,
                    toUpdateResult(updateId, existing.status(), existing.result(), existing.failure()));
            return;
        }
        Object failure = attributes.get(HistoryFields.FAILURE);
        Map<String, Object> data = updateEventData(attributes, existing);
        data.put(HistoryFields.FAILURE, failure);
        appendEvent(events, state, now, EventTypes.WORKFLOW_EXECUTION_UPDATE_REJECTED, data);
        result.updateOutcomes.put(
                updateId, new UpdateWorkflowResult(updateId, HistoryFields.UPDATE_REJECTED, null, failure));
    }

    private static Map<String, Object> updateEventData(
            Map<String, Object> attributes, WorkflowState.UpdateRecord existing) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.UPDATE_ID, Json.requiredString(attributes, HistoryFields.UPDATE_ID).trim());
        if (existing != null) {
            data.put(HistoryFields.UPDATE_NAME, existing.name());
            data.put(HistoryFields.INPUT, existing.input());
            if (existing.requestId() != null) {
                data.put(HistoryFields.REQUEST_ID, existing.requestId());
            }
        } else {
            data.put(HistoryFields.UPDATE_NAME, Json.string(attributes, HistoryFields.UPDATE_NAME));
            data.put(HistoryFields.INPUT, attributes.get(HistoryFields.INPUT));
        }
        return data;
    }

    private static UpdateWorkflowResult toUpdateResult(
            String updateId, String status, Object result, Object failure) {
        String stage =
                HistoryFields.UPDATE_REQUESTED.equals(status)
                        ? HistoryFields.UPDATE_ACCEPTED
                        : status;
        return new UpdateWorkflowResult(updateId, stage, result, failure);
    }

    private static void applyScheduleActivity(
            TaskToken token,
            ExecutionRecord execution,
            WorkflowState state,
            int shardId,
            Instant now,
            Map<String, Object> attributes,
            Set<String> activityIds,
            List<HistoryEvent> events,
            List<ShardTask> tasks) {
        String activityId = Json.requiredString(attributes, HistoryFields.ACTIVITY_ID).trim();
        String activityType = Json.requiredString(attributes, HistoryFields.ACTIVITY_TYPE);
        String taskQueue = Json.string(attributes, HistoryFields.TASK_QUEUE);
        if (taskQueue == null || taskQueue.isBlank()) {
            taskQueue = execution.taskQueue();
        }
        if (!activityIds.add(activityId)) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Duplicate open activity id: " + activityId);
        }
        long startToClose =
                Json.longValue(
                        attributes,
                        HistoryFields.START_TO_CLOSE_TIMEOUT_MS,
                        HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS);
        if (startToClose <= 0) {
            startToClose = HistorySupport.DEFAULT_START_TO_CLOSE_TIMEOUT_MS;
        }
        long scheduleToStart =
                Math.max(
                        0,
                        Json.longValue(attributes, HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS, 0));
        long scheduleToClose =
                Math.max(
                        0,
                        Json.longValue(attributes, HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, 0));
        long heartbeat =
                Math.max(0, Json.longValue(attributes, HistoryFields.HEARTBEAT_TIMEOUT_MS, 0));
        Object input = attributes.get(HistoryFields.INPUT);
        Object retryPolicy = attributes.get(HistoryFields.RETRY_POLICY);
        long scheduledEventId = nextEventId(events);
        String idempotencyKey = Json.string(attributes, HistoryFields.IDEMPOTENCY_KEY);
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            idempotencyKey = token.runId() + ":" + scheduledEventId + ":" + activityId;
        }
        Map<String, Object> scheduledData = new LinkedHashMap<>();
        scheduledData.put(HistoryFields.ACTIVITY_ID, activityId);
        scheduledData.put(HistoryFields.ACTIVITY_TYPE, activityType);
        scheduledData.put(HistoryFields.TASK_QUEUE, taskQueue);
        scheduledData.put(HistoryFields.INPUT, input);
        scheduledData.put(HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS, scheduleToStart);
        scheduledData.put(HistoryFields.START_TO_CLOSE_TIMEOUT_MS, startToClose);
        scheduledData.put(HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, scheduleToClose);
        scheduledData.put(HistoryFields.HEARTBEAT_TIMEOUT_MS, heartbeat);
        scheduledData.put(HistoryFields.RETRY_POLICY, retryPolicy);
        scheduledData.put(HistoryFields.IDEMPOTENCY_KEY, idempotencyKey);
        HistoryEvent scheduled =
                new HistoryEvent(
                        scheduledEventId,
                        now,
                        EventTypes.ACTIVITY_TASK_SCHEDULED,
                        Json.write(scheduledData));
        events.add(scheduled);
        state.apply(scheduled);

        String retryPolicyJson = retryPolicy == null ? null : Json.write(retryPolicy);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.NAMESPACE_ID, token.namespaceId().toString());
        payload.put(HistoryFields.WORKFLOW_ID, token.workflowId());
        payload.put(HistoryFields.RUN_ID, token.runId().toString());
        payload.put(HistoryFields.WORKFLOW_TYPE, execution.workflowType());
        payload.put(HistoryFields.TASK_QUEUE, taskQueue);
        payload.put(HistoryFields.ACTIVITY_ID, activityId);
        payload.put(HistoryFields.ACTIVITY_TYPE, activityType);
        payload.put(HistoryFields.INPUT, input);
        payload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduled.eventId());
        payload.put(HistoryFields.ATTEMPT, 1);
        payload.put(HistoryFields.START_TO_CLOSE_TIMEOUT_MS, startToClose);
        payload.put(HistoryFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, scheduleToClose);
        payload.put(HistoryFields.SCHEDULE_TO_START_TIMEOUT_MS, scheduleToStart);
        payload.put(HistoryFields.HEARTBEAT_TIMEOUT_MS, heartbeat);
        payload.put(HistoryFields.RETRY_POLICY_JSON, retryPolicyJson);
        payload.put(HistoryFields.IDEMPOTENCY_KEY, idempotencyKey);
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_ADD_ACTIVITY_TASK)
                        .namespaceId(token.namespaceId())
                        .workflowId(token.workflowId())
                        .runId(token.runId())
                        .visibilityTime(now)
                        .payloadJson(Json.write(payload))
                        .createdAt(now)
                        .dedupeKey(
                                "transfer:act:"
                                        + token.runId()
                                        + ":"
                                        + scheduled.eventId()
                                        + ":1")
                        .build());
        if (scheduleToStart > 0) {
            Map<String, Object> timerPayload = new LinkedHashMap<>();
            timerPayload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduled.eventId());
            timerPayload.put(HistoryFields.ACTIVITY_ID, activityId);
            timerPayload.put(HistoryFields.ATTEMPT, 1);
            timerPayload.put(HistoryFields.TIMEOUT_TYPE, EventTypes.TIMEOUT_SCHEDULE_TO_START);
            tasks.add(
                    HistorySupport.timerTask(
                            execution,
                            EventTypes.SHARD_TASK_ACTIVITY_TIMEOUT,
                            now.plusMillis(scheduleToStart),
                            now,
                            "timer:act:s2s:" + token.runId() + ":" + scheduled.eventId() + ":1",
                            timerPayload));
        }
        if (scheduleToClose > 0) {
            Map<String, Object> timerPayload = new LinkedHashMap<>();
            timerPayload.put(HistoryFields.SCHEDULED_EVENT_ID, scheduled.eventId());
            timerPayload.put(HistoryFields.ACTIVITY_ID, activityId);
            timerPayload.put(HistoryFields.TIMEOUT_TYPE, EventTypes.TIMEOUT_SCHEDULE_TO_CLOSE);
            tasks.add(
                    HistorySupport.timerTask(
                            execution,
                            EventTypes.SHARD_TASK_ACTIVITY_TIMEOUT,
                            now.plusMillis(scheduleToClose),
                            now,
                            "timer:act:s2c:" + token.runId() + ":" + scheduled.eventId(),
                            timerPayload));
        }
    }
}
