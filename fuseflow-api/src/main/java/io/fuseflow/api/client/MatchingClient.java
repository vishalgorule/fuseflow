package io.fuseflow.api.client;

import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Boundary from the API service to the matching service for task queue reads and admin updates.
 */
public interface MatchingClient {

    List<TaskQueueMetadata> listTaskQueues(UUID namespaceId);

    TaskQueueMetadata getTaskQueue(UUID namespaceId, String queueName);

    TaskQueueDescription describe(UUID namespaceId, String queueName);

    TaskQueueMetadata updateRateLimit(
            UUID namespaceId, String queueName, Integer rateLimitOpsPerSec);

    TaskQueueMetadata updateVersioningRules(
            UUID namespaceId, String queueName, Map<String, Object> body);

    void deleteNamespaceData(UUID namespaceId);
}
