package io.fuseflow.history.engine;

import io.fuseflow.history.json.Json;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds close-time tasks: visibility close, parent notification, and parent close policy tasks.
 */
final class ClosingTasks {

    private ClosingTasks() {
    }

    static List<ShardTask> forClose(
            ExecutionRecord execution,
            WorkflowState state,
            Instant now,
            String parentStatus,
            Object result,
            Object failure,
            Object details,
            long lastEventId,
            boolean notifyParent,
            long retentionMs) {
        List<ShardTask> tasks = new ArrayList<>();
        tasks.add(HistorySupport.visibilityCloseTask(execution, now, lastEventId));
        tasks.add(HistorySupport.retentionTask(execution, now, retentionMs));
        if (notifyParent
                && state.parentWorkflowId() != null
                && state.parentRunId() != null
                && state.parentInitiatedEventId() > 0) {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put(HistoryFields.NAMESPACE_ID, execution.namespaceId().toString());
            payload.put(HistoryFields.PARENT_WORKFLOW_ID, state.parentWorkflowId());
            payload.put(HistoryFields.PARENT_RUN_ID, state.parentRunId().toString());
            payload.put(
                    HistoryFields.PARENT_INITIATED_EVENT_ID, state.parentInitiatedEventId());
            payload.put(HistoryFields.CHILD_WORKFLOW_ID, execution.workflowId());
            payload.put(HistoryFields.RUN_ID, execution.runId().toString());
            payload.put(HistoryFields.WORKFLOW_TYPE, execution.workflowType());
            payload.put(HistoryFields.CHILD_STATUS, parentStatus);
            payload.put(HistoryFields.RESULT, result);
            payload.put(HistoryFields.FAILURE, failure);
            payload.put(HistoryFields.DETAILS, details);
            tasks.add(
                    ShardTask.builder()
                            .shardId(execution.shardId())
                            .kind(ShardTaskKind.TRANSFER)
                            .type(EventTypes.SHARD_TASK_NOTIFY_PARENT)
                            .namespaceId(execution.namespaceId())
                            .workflowId(execution.workflowId())
                            .runId(execution.runId())
                            .visibilityTime(now)
                            .payloadJson(Json.write(payload))
                            .createdAt(now)
                            .dedupeKey(
                                    "notifyparent:"
                                            + execution.runId()
                                            + ":"
                                            + parentStatus
                                            + ":"
                                            + lastEventId)
                            .build());
        }
        for (WorkflowState.PendingChild child : state.pendingChildren()) {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put(HistoryFields.NAMESPACE_ID, execution.namespaceId().toString());
            payload.put(HistoryFields.CHILD_WORKFLOW_ID, child.childWorkflowId());
            payload.put(
                    HistoryFields.RUN_ID,
                    child.runId() == null ? null : child.runId().toString());
            payload.put(HistoryFields.WORKFLOW_TYPE, child.workflowType());
            payload.put(
                    HistoryFields.PARENT_CLOSE_POLICY,
                    child.parentClosePolicy() == null
                            ? EventTypes.PARENT_CLOSE_TERMINATE
                            : child.parentClosePolicy());
            tasks.add(
                    ShardTask.builder()
                            .shardId(execution.shardId())
                            .kind(ShardTaskKind.TRANSFER)
                            .type(EventTypes.SHARD_TASK_PARENT_CLOSE)
                            .namespaceId(execution.namespaceId())
                            .workflowId(execution.workflowId())
                            .runId(execution.runId())
                            .visibilityTime(now)
                            .payloadJson(Json.write(payload))
                            .createdAt(now)
                            .dedupeKey(
                                    "parentclose:"
                                            + execution.runId()
                                            + ":"
                                            + child.initiatedEventId())
                            .build());
        }
        return tasks;
    }

    static String statusFor(io.fuseflow.persistence.spi.model.WorkflowStatus status) {
        return switch (status) {
            case COMPLETED -> EventTypes.PARENT_EVENT_COMPLETED;
            case FAILED -> EventTypes.PARENT_EVENT_FAILED;
            case CANCELED -> EventTypes.PARENT_EVENT_CANCELED;
            case TIMED_OUT -> EventTypes.PARENT_EVENT_TIMED_OUT;
            case TERMINATED -> EventTypes.PARENT_EVENT_TERMINATED;
            default -> EventTypes.PARENT_EVENT_FAILED;
        };
    }
}
