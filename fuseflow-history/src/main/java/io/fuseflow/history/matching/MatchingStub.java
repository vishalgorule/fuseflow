package io.fuseflow.history.matching;

import io.fuseflow.history.model.PollActivityTaskRequest;
import io.fuseflow.history.model.PollWorkflowTaskRequest;
import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.model.MatchingTask;

import java.util.Optional;
import java.util.UUID;

/**
 * Matching boundary used by the history core. The matching service implements this with durable
 * task partitions, ownership leases, long poll, and dispatch.
 */
public interface MatchingStub {

    void enqueueWorkflowTask(WorkflowTaskRequest request);

    void enqueueActivityTask(ActivityTaskRequest request);

    void enqueueQueryTask(QueryTaskRequest request);

    Optional<MatchingTask> pollWorkflowTask(PollWorkflowTaskRequest request);

    Optional<MatchingTask> pollActivityTask(PollActivityTaskRequest request);

    void ack(MatchingTask task);

    TaskQueueDescription describe(UUID namespaceId, String queueName);
}
