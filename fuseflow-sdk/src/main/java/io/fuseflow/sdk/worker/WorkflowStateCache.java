package io.fuseflow.sdk.worker;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Bounded LRU cache of live sticky workflow state.
 */
final class WorkflowStateCache {

    private final Map<UUID, LiveWorkflow> entries;
    private final int maxEntries;

    WorkflowStateCache(int maxEntries) {
        this.maxEntries = Math.max(1, maxEntries);
        this.entries = new LinkedHashMap<>(16, 0.75f, true);
    }

    synchronized LiveWorkflow get(UUID runId) {
        return entries.get(runId);
    }

    synchronized void put(UUID runId, LiveWorkflow workflow) {
        LiveWorkflow old = entries.put(runId, workflow);
        if (old != null && old != workflow) {
            old.close();
        }
        trim();
    }

    synchronized void remove(UUID runId) {
        LiveWorkflow removed = entries.remove(runId);
        if (removed != null) {
            removed.close();
        }
    }

    synchronized void closeAll() {
        for (LiveWorkflow workflow : entries.values()) {
            workflow.close();
        }
        entries.clear();
    }

    private void trim() {
        while (entries.size() > maxEntries) {
            Iterator<Map.Entry<UUID, LiveWorkflow>> iterator = entries.entrySet().iterator();
            if (!iterator.hasNext()) {
                break;
            }
            LiveWorkflow eldest = iterator.next().getValue();
            iterator.remove();
            eldest.close();
        }
    }
}
