package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.WorkflowCommand;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Validates workflow commands and applies them to history events and transfer tasks.
 */
final class WorkflowCommandProcessor {

    static final int MAX_COMMANDS = 1_000;

    private WorkflowCommandProcessor() {
    }

    static void validate(List<WorkflowCommand> commands) {
        if (commands.size() > MAX_COMMANDS) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Too many commands: " + commands.size());
        }
        Set<String> activityIds = new HashSet<>();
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
            validateAttributes(command, activityIds);
        }
    }

    private static void validateAttributes(WorkflowCommand command, Set<String> activityIds) {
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
        WorkflowStatus closeStatus = null;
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
                case WorkflowCommands.COMPLETE_WORKFLOW_EXECUTION -> closeStatus =
                        appendClosed(
                                events,
                                now,
                                EventTypes.WORKFLOW_EXECUTION_COMPLETED,
                                HistoryFields.RESULT,
                                attributes.get(HistoryFields.RESULT),
                                WorkflowStatus.COMPLETED);
                case WorkflowCommands.FAIL_WORKFLOW_EXECUTION -> closeStatus =
                        appendClosed(
                                events,
                                now,
                                EventTypes.WORKFLOW_EXECUTION_FAILED,
                                HistoryFields.FAILURE,
                                attributes.get(HistoryFields.FAILURE),
                                WorkflowStatus.FAILED);
                case WorkflowCommands.CANCEL_WORKFLOW_EXECUTION -> closeStatus =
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
        return closeStatus;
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
                        HistorySupport.lastEventId(events) + 1,
                        now,
                        eventType,
                        Json.write(data)));
        return status;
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
        long scheduledEventId = HistorySupport.lastEventId(events) + 1;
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
