package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.VisibilityPage;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.Map;
import java.util.UUID;

/**
 * Eventual-consistency workflow visibility index.
 */
public interface VisibilityStore {

    /**
     * Idempotent upsert of a started workflow row by (namespace, workflow, run).
     */
    void recordStarted(VisibilityRecord record);

    /**
     * Updates status, close time, and history length. Inserts the row if it is missing.
     */
    void recordClosed(VisibilityRecord record);

    /**
     * Replaces the indexed attribute rows for the run. Idempotent.
     */
    void upsertSearchAttributes(
            UUID namespaceId, String workflowId, UUID runId, Map<String, AttributeValue> attributes);

    /**
     * Lists executions with stable keyset pagination. The page token is invalidated when the query,
     * order, or namespace changes.
     */
    VisibilityPage list(
            UUID namespaceId, VisibilityQuery query, OrderBy orderBy, String pageToken, int pageSize);

    long count(UUID namespaceId, VisibilityQuery query);

    void delete(UUID namespaceId, String workflowId, UUID runId);

    /**
     * Deletes all visibility rows for a namespace (namespace deletion).
     */
    void deleteNamespace(UUID namespaceId);

    /**
     * Returns true when any indexed visibility attribute row uses this attribute name.
     */
    default boolean isSearchAttributeInUse(String name) {
        return false;
    }
}
