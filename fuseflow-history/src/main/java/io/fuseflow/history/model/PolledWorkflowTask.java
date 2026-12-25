package io.fuseflow.history.model;

import io.fuseflow.persistence.spi.model.HistoryEvent;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Workflow task delivered to a worker. The shard owner already recorded WorkflowTaskStarted.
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
        List<HistoryEvent> history) {
}
