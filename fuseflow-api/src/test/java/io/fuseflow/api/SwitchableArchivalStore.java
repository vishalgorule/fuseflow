package io.fuseflow.api;

import io.fuseflow.persistence.spi.ArchivalException;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.model.VisibilityRecord;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory archival store for API tests. Tests can make writes fail and inspect the namespace
 * archive URI used for each run.
 */
final class SwitchableArchivalStore implements ArchivalStore {

    private final Map<String, byte[]> history = new ConcurrentHashMap<>();
    private final Map<String, String> visibility = new ConcurrentHashMap<>();
    private final Map<String, String> historyArchivalUris = new ConcurrentHashMap<>();
    private final Map<String, String> visibilityArchivalUris = new ConcurrentHashMap<>();
    private volatile boolean fail;

    void fail(boolean value) {
        this.fail = value;
    }

    void reset() {
        this.fail = false;
        history.clear();
        visibility.clear();
        historyArchivalUris.clear();
        visibilityArchivalUris.clear();
    }

    String historyArchivalUri(UUID runId) {
        return historyArchivalUris.get(runId.toString());
    }

    String visibilityArchivalUri(UUID runId) {
        return visibilityArchivalUris.get(runId.toString());
    }

    boolean hasHistory(UUID runId) {
        return historyArchivalUris.containsKey(runId.toString())
                && history.values().stream().anyMatch(bytes -> bytes.length > 0);
    }

    @Override
    public String archiveHistory(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            byte[] historyJsonl) {
        historyArchivalUris.put(runId.toString(), archivalUri == null ? "" : archivalUri);
        if (fail) {
            throw new ArchivalException("archive store down");
        }
        String uri = "mem://" + key(namespaceId, namespaceName, workflowId, runId, "history.jsonl");
        history.put(uri, historyJsonl);
        return uri;
    }

    @Override
    public String archiveVisibility(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            VisibilityRecord record) {
        visibilityArchivalUris.put(runId.toString(), archivalUri == null ? "" : archivalUri);
        if (fail) {
            throw new ArchivalException("archive store down");
        }
        String uri =
                "mem://" + key(namespaceId, namespaceName, workflowId, runId, "visibility.json");
        visibility.put(uri, record.status().name());
        return uri;
    }

    @Override
    public Optional<byte[]> getArchivedHistory(String objectUri) {
        return Optional.ofNullable(history.get(objectUri));
    }

    private static String key(
            UUID namespaceId,
            String namespaceName,
            String workflowId,
            UUID runId,
            String file) {
        return namespaceId + "/" + namespaceName + "/" + workflowId + "/" + runId + "/" + file;
    }
}
