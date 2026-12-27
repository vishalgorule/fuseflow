package io.fuseflow.contracts.model;

import io.fuseflow.contracts.model.HistoryEvent;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Workflow task delivered to a worker. The shard owner already recorded WorkflowTaskStarted.
 * A query delivery uses the same record with {@code query} set and task token empty; queries do
 * not write history events.
 */
public record PolledWorkflowTask(
        String taskToken,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        String workflowType,
        String taskQueue,
        long scheduledEventId,
        long startedEventId,
        int attempt,
        long previousStartedEventId,
        Instant scheduledTime,
        Instant startedTime,
        List<HistoryEvent> history,
        boolean sticky,
        String stickyQueueName,
        long historyLength,
        String nextPageToken,
        List<PendingUpdate> pendingUpdates,
        boolean cancelRequested,
        QueryTask query,
        String buildId) {

    public PolledWorkflowTask {
        pendingUpdates = pendingUpdates == null ? List.of() : List.copyOf(pendingUpdates);
    }

    public PolledWorkflowTask(
            String taskToken,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String workflowType,
            String taskQueue,
            long scheduledEventId,
            long startedEventId,
            int attempt,
            long previousStartedEventId,
            Instant scheduledTime,
            Instant startedTime,
            List<HistoryEvent> history) {
        this(
                taskToken,
                namespaceId,
                workflowId,
                runId,
                workflowType,
                taskQueue,
                scheduledEventId,
                startedEventId,
                attempt,
                previousStartedEventId,
                scheduledTime,
                startedTime,
                history,
                false,
                null,
                history == null ? 0 : history.size(),
                null,
                List.of(),
                false,
                null,
                null);
    }

    public record PendingUpdate(
            String updateId, String name, Object input, String requestId) {
    }

    public record QueryTask(
            String queryId,
            String queryType,
            Object queryArgs,
            boolean strong,
            UUID matchingTaskId,
            String queueName,
            String partitionKey,
            Instant scheduledTime) {
    }
}
