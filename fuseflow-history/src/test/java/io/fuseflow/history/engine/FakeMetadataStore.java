package io.fuseflow.history.engine;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Namespace.NamespaceStatus;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Minimal metadata store fake that only serves namespaces for history engine tests.
 */
final class FakeMetadataStore implements MetadataStore {

    private final Map<UUID, Namespace> namespaces = new LinkedHashMap<>();
    private final Map<String, SearchAttribute> searchAttributes = new LinkedHashMap<>();

    void registerNamespace(UUID namespaceId, String name) {
        namespaces.put(
                namespaceId,
                Namespace.builder()
                        .namespaceId(namespaceId)
                        .name(name)
                        .status(NamespaceStatus.REGISTERED)
                        .retentionDays(30)
                        .build());
    }

    @Override
    public Namespace getNamespace(UUID namespaceId) {
        return namespaces.get(namespaceId);
    }

    @Override
    public Namespace getNamespaceByName(String name) {
        return namespaces.values().stream()
                .filter(namespace -> namespace.name().equals(name))
                .findFirst()
                .orElse(null);
    }

    @Override
    public Namespace createNamespace(Namespace namespace) {
        namespaces.put(namespace.namespaceId(), namespace);
        return namespace;
    }

    @Override
    public Namespace updateNamespace(Namespace namespace, long expectedVersion) {
        namespaces.put(namespace.namespaceId(), namespace);
        return namespace;
    }

    @Override
    public void deleteNamespace(UUID namespaceId) {
        namespaces.remove(namespaceId);
    }

    @Override
    public List<Namespace> listNamespaces() {
        return List.copyOf(namespaces.values());
    }

    @Override
    public SearchAttribute registerSearchAttribute(SearchAttribute attribute) {
        searchAttributes.put(attribute.name(), attribute);
        return attribute;
    }

    @Override
    public List<SearchAttribute> listSearchAttributes() {
        return List.copyOf(searchAttributes.values());
    }

    @Override
    public void removeSearchAttribute(String name) {
        searchAttributes.remove(name);
    }

    @Override
    public void upsertNode(ServiceNode node) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<ServiceNode> listLiveNodes(Instant heartbeatAfter) {
        return List.of();
    }

    @Override
    public void deleteNode(String nodeId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public TaskQueueMetadata getTaskQueue(UUID namespaceId, String name) {
        return null;
    }

    @Override
    public TaskQueueMetadata getOrCreateTaskQueue(UUID namespaceId, String name, Instant now) {
        throw new UnsupportedOperationException();
    }

    @Override
    public TaskQueueMetadata upsertTaskQueue(TaskQueueMetadata metadata) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<TaskQueueMetadata> listTaskQueues(UUID namespaceId) {
        return List.of();
    }

    @Override
    public RequestIdRecord getRequestIdRecord(
            UUID namespaceId, String workflowId, String requestId) {
        return null;
    }

    @Override
    public void putRequestIdRecord(RequestIdRecord record) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        return null;
    }

    @Override
    public ClusterMetadata createClusterIfAbsent(
            ClusterMetadata metadata, List<ShardGroup> groups, List<ShardPlacement> placements) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<ShardGroup> listShardGroups() {
        return List.of();
    }

    @Override
    public List<ShardPlacement> listShardPlacements() {
        return List.of();
    }

    @Override
    public ShardPlacement getShardPlacement(int shardId) {
        return null;
    }
}
