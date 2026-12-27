package io.fuseflow.history.engine;

import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.VisibilityPage;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.List;
import java.util.Map;
import java.util.UUID;

final class FakeVisibilityStore implements VisibilityStore {

    @Override
    public void recordStarted(VisibilityRecord record) {
    }

    @Override
    public void recordClosed(VisibilityRecord record) {
    }

    @Override
    public void upsertSearchAttributes(
            UUID namespaceId, String workflowId, UUID runId, Map<String, AttributeValue> attributes) {
    }

    @Override
    public VisibilityPage list(
            UUID namespaceId, VisibilityQuery query, OrderBy orderBy, String pageToken, int pageSize) {
        return new VisibilityPage(List.of(), null);
    }

    @Override
    public long count(UUID namespaceId, VisibilityQuery query) {
        return 0;
    }

    @Override
    public void delete(UUID namespaceId, String workflowId, UUID runId) {
    }

    @Override
    public void deleteNamespace(UUID namespaceId) {
    }
}
