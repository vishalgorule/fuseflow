package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Cluster metadata: namespaces, search attributes, node membership, task queue metadata, and
 * request id records.
 */
public interface MetadataStore {

    Namespace createNamespace(Namespace namespace);

    Namespace getNamespace(UUID namespaceId);

    Namespace getNamespaceByName(String name);

    /**
     * Conditional update by version. Fails with {@link StoreException.Conflict} if the current
     * version differs from {@code expectedVersion}.
     */
    Namespace updateNamespace(Namespace namespace, long expectedVersion);

    void deleteNamespace(UUID namespaceId);

    List<Namespace> listNamespaces();

    SearchAttribute registerSearchAttribute(SearchAttribute attribute);

    List<SearchAttribute> listSearchAttributes();

    void removeSearchAttribute(String name);

    void upsertNode(ServiceNode node);

    List<ServiceNode> listLiveNodes(Instant heartbeatAfter);

    void deleteNode(String nodeId);

    TaskQueueMetadata getTaskQueue(UUID namespaceId, String name);

    /**
     * Creates the task queue row with defaults if absent. Used for lazy creation on first use.
     */
    TaskQueueMetadata getOrCreateTaskQueue(UUID namespaceId, String name, Instant now);

    TaskQueueMetadata upsertTaskQueue(TaskQueueMetadata metadata);

    List<TaskQueueMetadata> listTaskQueues(UUID namespaceId);

    /**
     * Returns the record only if it exists and has not expired.
     */
    RequestIdRecord getRequestIdRecord(UUID namespaceId, String workflowId, String requestId);

    /**
     * Inserts the record if absent. Idempotent: an existing record is kept.
     */
    void putRequestIdRecord(RequestIdRecord record);
}
