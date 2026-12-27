package io.fuseflow.api.service;

import io.fuseflow.api.client.MatchingClient;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/**
 * Task queue operations shared by REST and gRPC adapters. Queue metadata and backlog live in
 * matching.
 */
@Service
public class TaskQueueService {

    private final MatchingClient matchingClient;
    private final NamespaceLookup namespaceLookup;

    public TaskQueueService(MatchingClient matchingClient, NamespaceLookup namespaceLookup) {
        this.matchingClient = matchingClient;
        this.namespaceLookup = namespaceLookup;
    }

    public List<TaskQueueMetadata> list(String namespaceName) {
        Namespace namespace = namespaceLookup.require(namespaceName);
        return matchingClient.listTaskQueues(namespace.namespaceId());
    }

    public TaskQueueDescription describe(String namespaceName, String queueName) {
        Namespace namespace = namespaceLookup.require(namespaceName);
        return matchingClient.describe(namespace.namespaceId(), queueName);
    }

    public TaskQueueMetadata updateRateLimit(
            String namespaceName, String queueName, Map<String, Object> body) {
        Namespace namespace = namespaceLookup.require(namespaceName);
        Integer rateLimit = null;
        if (body != null) {
            String key =
                    body.containsKey("rateLimitOpsPerSec")
                            ? "rateLimitOpsPerSec"
                            : body.containsKey("rate_limit_ops_per_sec")
                                    ? "rate_limit_ops_per_sec"
                                    : null;
            if (key != null && body.get(key) != null) {
                rateLimit = Json.intValue(body, key, 0);
                if (rateLimit < 0) {
                    throw new HistoryException(
                            Code.INVALID_ARGUMENT, "rateLimitOpsPerSec must not be negative");
                }
            }
        }
        return matchingClient.updateRateLimit(namespace.namespaceId(), queueName, rateLimit);
    }

    public TaskQueueMetadata getVersioningRules(String namespaceName, String queueName) {
        Namespace namespace = namespaceLookup.require(namespaceName);
        return requireQueue(namespace, queueName);
    }

    public TaskQueueMetadata updateVersioningRules(
            String namespaceName, String queueName, Map<String, Object> body) {
        Namespace namespace = namespaceLookup.require(namespaceName);
        try {
            if (body != null) {
                io.fuseflow.contracts.model.WorkerVersioningRules.fromMap(body);
            }
        } catch (IllegalArgumentException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, e.getMessage());
        }
        return matchingClient.updateVersioningRules(namespace.namespaceId(), queueName, body);
    }

    private TaskQueueMetadata requireQueue(Namespace namespace, String queueName) {
        TaskQueueMetadata metadata =
                matchingClient.getTaskQueue(namespace.namespaceId(), queueName);
        if (metadata == null) {
            throw new HistoryException(Code.NOT_FOUND, "Task queue not found: " + queueName);
        }
        return metadata;
    }
}
