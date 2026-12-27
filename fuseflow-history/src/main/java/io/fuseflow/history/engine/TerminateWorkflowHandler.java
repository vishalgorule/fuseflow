package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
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
 * Terminate transition: closes a running workflow without a worker response.
 */
final class TerminateWorkflowHandler {

    private final HistorySupport support;

    TerminateWorkflowHandler(HistorySupport support) {
        this.support = support;
    }

    void terminate(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String reason,
            Object details,
            String identity) {
        HistorySupport.requireText(workflowId, "workflowId");
        int shardId = support.shardIdFor(namespaceId, workflowId);
        long rangeId = support.ensureOwned(shardId);
        UUID effectiveRunId = support.resolveRunId(shardId, namespaceId, workflowId, runId);
        LoadedExecution loaded = support.load(shardId, namespaceId, workflowId, effectiveRunId);
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Workflow is already closed: " + execution.status());
        }
        Instant now = support.now();
        long nextEventId = execution.nextEventId();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.REASON, reason);
        data.put(HistoryFields.DETAILS, details);
        data.put(HistoryFields.IDENTITY, identity);
        HistoryEvent terminated =
                new HistoryEvent(
                        nextEventId, now, EventTypes.WORKFLOW_EXECUTION_TERMINATED, Json.write(data));
        WorkflowState state = loaded.state();
        List<ShardTask> tasks =
                new ArrayList<>(
                        ClosingTasks.forClose(
                                execution,
                                state,
                                now,
                                EventTypes.PARENT_EVENT_TERMINATED,
                                null,
                                Map.of(
                                        HistoryFields.REASON,
                                        reason == null ? "" : reason,
                                        HistoryFields.DETAILS,
                                        details == null ? "" : details),
                                details,
                                nextEventId,
                                true,
                                support.retentionMillis(execution)));
        tasks.add(HistorySupport.replicationTask(execution, List.of(terminated), now));
        state.clear();
        ExecutionUpdateRequest update =
                support.updateBuilder(shardId, rangeId, execution)
                        .events(List.of(terminated))
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(nextEventId, state.toSnapshotJson(), now))
                        .closeStatus(WorkflowStatus.TERMINATED)
                        .closeTime(now)
                        .retentionDays(support.retentionDaysFor(execution))
                        .build();
        support.apply(update);
    }
}
