package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.model.WorkflowDescription;
import io.fuseflow.history.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.HistoryEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Read-only history queries: workflow description and paged history.
 */
final class WorkflowQueryHandler {

    private static final int MAX_HISTORY_PAGE_EVENTS = 1_000;
    private static final int DEFAULT_HISTORY_PAGE_BYTES = 1_000_000;

    private final HistorySupport support;

    WorkflowQueryHandler(HistorySupport support) {
        this.support = support;
    }

    WorkflowDescription describe(UUID namespaceId, String workflowId, UUID runId) {
        HistorySupport.requireText(workflowId, "workflowId");
        int shardId = support.shardIdFor(namespaceId, workflowId);
        UUID effectiveRunId = support.resolveRunId(shardId, namespaceId, workflowId, runId);
        LoadedExecution loaded = support.load(shardId, namespaceId, workflowId, effectiveRunId);
        ExecutionRecord execution = loaded.execution();
        WorkflowState state = loaded.state();
        WorkflowDescription.PendingWorkflowTask pendingWorkflowTask = null;
        WorkflowState.OpenWorkflowTask open = state.openWorkflowTask();
        if (open != null) {
            pendingWorkflowTask =
                    new WorkflowDescription.PendingWorkflowTask(
                            open.scheduledEventId(),
                            open.startedEventId(),
                            open.attempt(),
                            open.taskQueue(),
                            open.started());
        }
        List<WorkflowDescription.PendingActivity> pendingActivities = new ArrayList<>();
        for (WorkflowState.PendingActivity activity : state.pendingActivities()) {
            pendingActivities.add(
                    new WorkflowDescription.PendingActivity(
                            activity.activityId(),
                            activity.activityType(),
                            activity.taskQueue(),
                            activity.attempt(),
                            activity.scheduledEventId(),
                            activity.startedEventId(),
                            activity.started()));
        }
        return new WorkflowDescription(
                execution.namespaceId(),
                execution.workflowId(),
                execution.runId(),
                execution.workflowType(),
                execution.taskQueue(),
                execution.status(),
                execution.startTime(),
                execution.closeTime(),
                Math.max(0, execution.nextEventId() - 1),
                execution.buildId(),
                execution.memoJson(),
                execution.searchAttributesJson(),
                pendingWorkflowTask,
                List.copyOf(pendingActivities));
    }

    WorkflowHistory history(
            UUID namespaceId, String workflowId, UUID runId, long fromEventId, int maxBytes) {
        HistorySupport.requireText(workflowId, "workflowId");
        if (fromEventId < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "fromEventId must not be negative");
        }
        int shardId = support.shardIdFor(namespaceId, workflowId);
        UUID effectiveRunId = support.resolveRunId(shardId, namespaceId, workflowId, runId);
        LoadedExecution loaded = support.load(shardId, namespaceId, workflowId, effectiveRunId);
        long historyLength = Math.max(0, loaded.execution().nextEventId() - 1);
        long from = fromEventId <= 0 ? 1 : fromEventId;
        int bytes = maxBytes <= 0 ? DEFAULT_HISTORY_PAGE_BYTES : maxBytes;
        List<HistoryEvent> events =
                support.executionStore()
                        .getHistory(
                                shardId, namespaceId, workflowId, effectiveRunId, from, historyLength, bytes);
        boolean truncated = false;
        if (events.size() > MAX_HISTORY_PAGE_EVENTS) {
            events = new ArrayList<>(events.subList(0, MAX_HISTORY_PAGE_EVENTS));
            truncated = true;
        }
        String nextPageToken = null;
        if (!events.isEmpty()) {
            long lastId = events.get(events.size() - 1).eventId();
            if (truncated || lastId < historyLength) {
                nextPageToken = String.valueOf(lastId + 1);
            }
        }
        return new WorkflowHistory(List.copyOf(events), nextPageToken);
    }
}
