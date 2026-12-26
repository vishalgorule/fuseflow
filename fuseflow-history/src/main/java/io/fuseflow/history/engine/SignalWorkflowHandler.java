package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.SignalWorkflowRequest;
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
 * Signal and cooperative cancel transitions on a running workflow.
 */
final class SignalWorkflowHandler {

    private final HistorySupport support;

    SignalWorkflowHandler(HistorySupport support) {
        this.support = support;
    }

    void signal(SignalWorkflowRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Signal request is required");
        }
        HistorySupport.requireText(request.workflowId(), "workflowId");
        HistorySupport.requireText(request.signalName(), "signalName");
        int shardId = support.shardIdFor(request.namespaceId(), request.workflowId());
        long rangeId = support.ensureOwned(shardId);
        UUID runId = support.resolveRunId(shardId, request.namespaceId(), request.workflowId(), request.runId());
        LoadedExecution loaded = support.load(shardId, request.namespaceId(), request.workflowId(), runId);
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Workflow is closed: " + execution.status());
        }
        String requestId = HistorySupport.blankToNull(request.requestId());
        if (requestId != null && signalAlreadyRecorded(shardId, request.namespaceId(), request.workflowId(), runId, requestId)) {
            return;
        }
        WorkflowState state = loaded.state();
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.SIGNAL_NAME, request.signalName().trim());
        data.put(HistoryFields.INPUT, request.input());
        if (requestId != null) {
            data.put(HistoryFields.REQUEST_ID, requestId);
        }
        data.put(HistoryFields.IDENTITY, request.identity());
        HistoryEvent signaled =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_EXECUTION_SIGNALED,
                        Json.write(data));
        events.add(signaled);
        state.apply(signaled);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(shardId, execution, state, events, now));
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

    void requestCancel(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String cause,
            String identity) {
        HistorySupport.requireText(workflowId, "workflowId");
        int shardId = support.shardIdFor(namespaceId, workflowId);
        long rangeId = support.ensureOwned(shardId);
        UUID effectiveRunId = support.resolveRunId(shardId, namespaceId, workflowId, runId);
        LoadedExecution loaded = support.load(shardId, namespaceId, workflowId, effectiveRunId);
        ExecutionRecord execution = loaded.execution();
        if (execution.status() != WorkflowStatus.RUNNING) {
            return;
        }
        WorkflowState state = loaded.state();
        if (state.cancelRequested()) {
            return;
        }
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.CAUSE, cause);
        data.put(HistoryFields.IDENTITY, identity);
        HistoryEvent cancelRequested =
                new HistoryEvent(
                        execution.nextEventId(),
                        now,
                        EventTypes.WORKFLOW_EXECUTION_CANCEL_REQUESTED,
                        Json.write(data));
        events.add(cancelRequested);
        state.apply(cancelRequested);
        List<ShardTask> tasks =
                new ArrayList<>(
                        WorkflowTaskScheduler.scheduleIfAbsent(shardId, execution, state, events, now));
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

    private boolean signalAlreadyRecorded(
            int shardId, UUID namespaceId, String workflowId, UUID runId, String requestId) {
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
        for (HistoryEvent event : history) {
            if (EventTypes.WORKFLOW_EXECUTION_SIGNALED.equals(event.eventType())) {
                Map<String, Object> data = Json.readMap(event.dataJson());
                if (requestId.equals(Json.string(data, HistoryFields.REQUEST_ID))) {
                    return true;
                }
            }
        }
        return false;
    }
}
