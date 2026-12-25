package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.Namespace;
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
 * Metadata store stub that serves only cluster metadata and shard placement.
 */
final class StubMetadataStore implements MetadataStore {

    ClusterMetadata metadata;
    final Map<Integer, ShardPlacement> placements = new LinkedHashMap<>();
    int metadataReads;
    int placementReads;

    void putPlacement(ShardPlacement placement) {
        placements.put(placement.shardId(), placement);
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        metadataReads++;
        return metadata;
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
        placementReads++;
        return List.copyOf(placements.values());
    }

    @Override
    public ShardPlacement getShardPlacement(int shardId) {
        return placements.get(shardId);
    }

    @Override
    public Namespace createNamespace(Namespace namespace) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Namespace getNamespace(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Namespace getNamespaceByName(String name) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Namespace updateNamespace(Namespace namespace, long expectedVersion) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void deleteNamespace(UUID namespaceId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<Namespace> listNamespaces() {
        throw new UnsupportedOperationException();
    }

    @Override
    public SearchAttribute registerSearchAttribute(SearchAttribute attribute) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<SearchAttribute> listSearchAttributes() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void removeSearchAttribute(String name) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void upsertNode(ServiceNode node) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<ServiceNode> listLiveNodes(Instant heartbeatAfter) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void deleteNode(String nodeId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public TaskQueueMetadata getTaskQueue(UUID namespaceId, String name) {
        throw new UnsupportedOperationException();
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
        throw new UnsupportedOperationException();
    }

    @Override
    public RequestIdRecord getRequestIdRecord(
            UUID namespaceId, String workflowId, String requestId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void putRequestIdRecord(RequestIdRecord record) {
        throw new UnsupportedOperationException();
    }
}
