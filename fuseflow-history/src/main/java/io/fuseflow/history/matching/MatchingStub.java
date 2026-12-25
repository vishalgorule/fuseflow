package io.fuseflow.history.matching;

import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.model.MatchingTask;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

/**
 * Temporary matching boundary for M2. A real matching service replaces this in M3 with the same
 * task payloads.
 */
public interface MatchingStub {

    void enqueueWorkflowTask(WorkflowTaskRequest request);

    void enqueueActivityTask(ActivityTaskRequest request);

    Optional<MatchingTask> pollWorkflowTask(UUID namespaceId, String queueName, Duration timeout);

    Optional<MatchingTask> pollActivityTask(UUID namespaceId, String queueName, Duration timeout);

    void ack(MatchingTask task);

    TaskQueueDescription describe(UUID namespaceId, String queueName);
}
