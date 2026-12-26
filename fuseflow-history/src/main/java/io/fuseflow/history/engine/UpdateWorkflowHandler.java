package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.model.UpdateWorkflowRequest;
import io.fuseflow.history.model.UpdateWorkflowResult;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Records update requests into durable workflow state and wakes callers when workers accept,
 * reject, or complete them. Duplicate update IDs return the stored outcome without rerunning.
 */
final class UpdateWorkflowHandler {

    private final HistorySupport support;
    private final UpdateCoordinator coordinator;

    UpdateWorkflowHandler(HistorySupport support, UpdateCoordinator coordinator) {
        this.support = support;
        this.coordinator = coordinator;
    }

    UpdateWorkflowResult update(UpdateWorkflowRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Update request is required");
        }
        HistorySupport.requireText(request.workflowId(), "workflowId");
        HistorySupport.requireText(request.updateId(), "updateId");
        HistorySupport.requireText(request.updateName(), "updateName");
        String waitStage = normalizeStage(request.waitForStage());
        int shardId = support.shardIdFor(request.namespaceId(), request.workflowId());
        long rangeId = support.ensureOwned(shardId);
        UUID runId = support.resolveRunId(shardId, request.namespaceId(), request.workflowId(), request.runId());
        LoadedExecution loaded = support.load(shardId, request.namespaceId(), request.workflowId(), runId);
        ExecutionRecord execution = loaded.execution();
        WorkflowState state = loaded.state();
        WorkflowState.UpdateRecord existing = state.findUpdate(request.updateId().trim());
        if (existing != null) {
            if (!HistoryFields.UPDATE_REQUESTED.equals(existing.status())) {
                return storedResult(existing, waitStage);
            }
            if (execution.status() != WorkflowStatus.RUNNING) {
                return storedResult(existing, waitStage);
            }
            CompletableFuture<UpdateWorkflowResult> future =
                    coordinator.prepare(runId, existing.updateId(), waitStage);
            return coordinator.await(runId, existing.updateId(), future, request.timeout());
        }
        if (execution.status() != WorkflowStatus.RUNNING) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Workflow is closed: " + execution.status());
        }
        String updateId = request.updateId().trim();
        CompletableFuture<UpdateWorkflowResult> future =
                coordinator.prepare(runId, updateId, waitStage);
        state.recordUpdateRequest(updateId, request.updateName().trim(), request.input(), null);
        Instant now = support.now();
        List<HistoryEvent> events = new ArrayList<>();
        List<ShardTask> tasks = new ArrayList<>();
        List<ShardTask> scheduled =
                WorkflowTaskScheduler.scheduleIfAbsent(shardId, execution, state, events, now);
        tasks.addAll(scheduled);
        if (!events.isEmpty()) {
            tasks.add(HistorySupport.replicationTask(execution, events, now));
        }
        long lastEventId = events.isEmpty() ? Math.max(0, execution.nextEventId() - 1) : HistorySupport.lastEventId(events);
        ExecutionUpdateRequest update =
                support.updateBuilder(shardId, rangeId, execution)
                        .events(events)
                        .tasks(tasks)
                        .snapshot(new ExecutionSnapshot(lastEventId, state.toSnapshotJson(), now))
                        .build();
        try {
            support.apply(update);
        } catch (RuntimeException e) {
            coordinator.cancel(runId, updateId, future);
            throw e;
        }
        return coordinator.await(runId, updateId, future, request.timeout());
    }

    private static String normalizeStage(String value) {
        if (value == null || value.isBlank()) {
            return "COMPLETED";
        }
        String normalized = value.trim().toUpperCase();
        if (!normalized.equals("ACCEPTED") && !normalized.equals("COMPLETED")) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unsupported wait stage: " + value);
        }
        return normalized;
    }

    private static UpdateWorkflowResult storedResult(
            WorkflowState.UpdateRecord record, String waitStage) {
        String stage = record.status();
        if ("ACCEPTED".equals(waitStage) && "COMPLETED".equals(stage)) {
            return new UpdateWorkflowResult(record.updateId(), "ACCEPTED", null, null);
        }
        return new UpdateWorkflowResult(
                record.updateId(), stage, record.result(), record.failure());
    }
}
