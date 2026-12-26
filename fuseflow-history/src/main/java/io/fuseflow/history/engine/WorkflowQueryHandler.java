package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.matching.QueryTaskRequest;
import io.fuseflow.history.model.QueryWorkflowResult;
import io.fuseflow.history.model.WorkflowDescription;
import io.fuseflow.history.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.WorkflowStatus;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.HistoryEvent;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Read-only history queries: workflow description and paged history.
 */
final class WorkflowQueryHandler {

    private static final int MAX_HISTORY_PAGE_EVENTS = 1_000;
    private static final int DEFAULT_HISTORY_PAGE_BYTES = 1_000_000;

    private final HistorySupport support;
    private final Map<String, PendingQuery> pendingQueries = new ConcurrentHashMap<>();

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
        List<WorkflowDescription.PendingChild> pendingChildren = new ArrayList<>();
        for (WorkflowState.PendingChild child : state.pendingChildren()) {
            pendingChildren.add(
                    new WorkflowDescription.PendingChild(
                            child.childWorkflowId(),
                            child.workflowType(),
                            child.taskQueue(),
                            child.parentClosePolicy(),
                            child.started(),
                            child.runId()));
        }
        List<WorkflowDescription.PendingTimer> pendingTimers = new ArrayList<>();
        for (WorkflowState.PendingTimer timer : state.pendingTimers()) {
            pendingTimers.add(
                    new WorkflowDescription.PendingTimer(timer.timerId(), timer.fireAt()));
        }
        List<WorkflowDescription.PendingUpdate> pendingUpdates = new ArrayList<>();
        for (WorkflowState.UpdateRecord update : state.pendingUpdateRequests()) {
            pendingUpdates.add(
                    new WorkflowDescription.PendingUpdate(
                            update.updateId(), update.name(), update.status()));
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
                List.copyOf(pendingActivities),
                state.cancelRequested(),
                pendingChildren,
                pendingTimers,
                pendingUpdates);
    }

    QueryWorkflowResult query(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String queryType,
            Object queryArgs,
            String consistency,
            String queryRejectCondition,
            Duration timeout) {
        HistorySupport.requireText(workflowId, "workflowId");
        HistorySupport.requireText(queryType, "queryType");
        boolean strong = true;
        if (consistency != null && !consistency.isBlank()) {
            String normalized = consistency.trim().toUpperCase();
            if ("STRONG".equals(normalized)) {
                strong = true;
            } else if ("EVENTUAL".equals(normalized)) {
                strong = false;
            } else {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Unsupported query consistency: " + consistency);
            }
        }
        int shardId = support.shardIdFor(namespaceId, workflowId);
        UUID effectiveRunId = support.resolveRunId(shardId, namespaceId, workflowId, runId);
        LoadedExecution loaded = support.load(shardId, namespaceId, workflowId, effectiveRunId);
        ExecutionRecord execution = loaded.execution();
        String reject =
                queryRejectCondition == null || queryRejectCondition.isBlank()
                        ? "NONE"
                        : queryRejectCondition.trim().toUpperCase();
        switch (reject) {
            case "NONE" -> {
                // Allowed for open and closed runs.
            }
            case "NOT_OPEN" -> {
                if (execution.status() != WorkflowStatus.RUNNING) {
                    throw new HistoryException(
                            Code.FAILED_PRECONDITION,
                            "Query rejected: workflow is not open (" + execution.status() + ")");
                }
            }
            case "NOT_COMPLETED_CLEANLY" -> {
                if (execution.status() != WorkflowStatus.COMPLETED) {
                    throw new HistoryException(
                            Code.FAILED_PRECONDITION,
                            "Query rejected: workflow did not complete cleanly ("
                                    + execution.status()
                                    + ")");
                }
            }
            default -> throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unknown query reject condition: " + queryRejectCondition);
        }
        String queryId = UUID.randomUUID().toString();
        CompletableFuture<QueryWorkflowResult> future = new CompletableFuture<>();
        PendingQuery pending =
                new PendingQuery(
                        future,
                        namespaceId,
                        workflowId,
                        effectiveRunId,
                        queryId,
                        execution.taskQueue(),
                        strong,
                        null,
                        null);
        pendingQueries.put(queryId, pending);
        try {
            support.matching()
                    .enqueueQueryTask(
                            new QueryTaskRequest(
                                    namespaceId,
                                    execution.taskQueue(),
                                    workflowId,
                                    effectiveRunId,
                                    queryId,
                                    queryType,
                                    queryArgs,
                                    strong));
        } catch (RuntimeException e) {
            pendingQueries.remove(queryId);
            throw e;
        }
        Duration effectiveTimeout =
                timeout == null || timeout.isNegative() ? Duration.ofSeconds(10) : timeout;
        try {
            return future.get(effectiveTimeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            ackPending(pendingQueries.remove(queryId));
            throw new HistoryException(
                    Code.DEADLINE_EXCEEDED, "Query timed out: " + queryType);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            ackPending(pendingQueries.remove(queryId));
            throw new HistoryException(Code.UNAVAILABLE, "Query interrupted");
        } catch (ExecutionException e) {
            ackPending(pendingQueries.remove(queryId));
            throw new HistoryException(Code.UNAVAILABLE, "Query failed: " + e.getMessage());
        }
    }

    boolean attachMatchingTask(String queryId, MatchingTask task) {
        PendingQuery existing = pendingQueries.get(queryId);
        if (existing == null) {
            return false;
        }
        if (existing.matchingTaskId() != null) {
            ackPending(existing);
        }
        PendingQuery updated =
                new PendingQuery(
                        existing.future(),
                        existing.namespaceId(),
                        existing.workflowId(),
                        existing.runId(),
                        existing.queryId(),
                        existing.queueName(),
                        existing.strong(),
                        task.taskId(),
                        task.partitionKey());
        return pendingQueries.replace(queryId, existing, updated);
    }

    void respondQueryCompleted(String queryId, Object result, Object failure) {
        HistorySupport.requireText(queryId, "queryId");
        PendingQuery pending = pendingQueries.remove(queryId);
        if (pending == null) {
            throw new HistoryException(Code.NOT_FOUND, "No pending query: " + queryId);
        }
        ackPending(pending);
        pending.future().complete(new QueryWorkflowResult(result, failure));
    }

    private void ackPending(PendingQuery pending) {
        if (pending == null || pending.matchingTaskId() == null) {
            return;
        }
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(pending.namespaceId())
                        .queueName(pending.queueName())
                        .partitionKey(pending.partitionKey())
                        .taskId(pending.matchingTaskId())
                        .kind(MatchingTaskKind.QUERY)
                        .routingKey(pending.workflowId())
                        .payloadJson("{}")
                        .build();
        try {
            support.matching().ack(task);
        } catch (RuntimeException ignored) {
            // Delivery lease expiry will clean up the query task.
        }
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

    private record PendingQuery(
            CompletableFuture<QueryWorkflowResult> future,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String queryId,
            String queueName,
            boolean strong,
            UUID matchingTaskId,
            String partitionKey) {
    }
}
