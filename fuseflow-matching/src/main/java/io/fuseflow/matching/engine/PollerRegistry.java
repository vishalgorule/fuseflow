package io.fuseflow.matching.engine;

import io.fuseflow.contracts.model.TaskQueueDescription.PollerInfo;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Last-seen worker pollers per task queue. Pollers are not registered by RPC; they are known while
 * they keep polling.
 */
final class PollerRegistry {

    private record QueueKey(UUID namespaceId, String queueName) {
    }

    private record PollerKey(String identity, boolean sticky, String partitionKey) {
    }

    private static final class Entry {
        private final PollerInfo info;
        private final Instant lastAccess;

        private Entry(PollerInfo info, Instant lastAccess) {
            this.info = info;
            this.lastAccess = lastAccess;
        }
    }

    private final Map<QueueKey, Map<PollerKey, Entry>> pollers = new ConcurrentHashMap<>();
    private final Duration activeWindow;

    PollerRegistry(Duration activeWindow) {
        this.activeWindow = activeWindow;
    }

    void touch(
            UUID namespaceId,
            String queueName,
            String identity,
            String buildId,
            boolean sticky,
            String partitionKey,
            Instant now) {
        QueueKey queueKey = new QueueKey(namespaceId, queueName);
        PollerKey pollerKey =
                new PollerKey(
                        identity == null || identity.isBlank() ? "anonymous" : identity,
                        sticky,
                        partitionKey);
        PollerInfo info =
                new PollerInfo(pollerKey.identity(), buildId, sticky, partitionKey, now);
        pollers.computeIfAbsent(queueKey, ignored -> new ConcurrentHashMap<>())
                .put(pollerKey, new Entry(info, now));
    }

    List<PollerInfo> list(UUID namespaceId, String queueName, Instant now) {
        Map<PollerKey, Entry> queue = pollers.get(new QueueKey(namespaceId, queueName));
        if (queue == null) {
            return List.of();
        }
        Instant cutoff = now.minus(activeWindow);
        List<PollerInfo> result = new ArrayList<>();
        for (Map.Entry<PollerKey, Entry> entry : queue.entrySet()) {
            Entry value = entry.getValue();
            if (value.lastAccess.isBefore(cutoff)) {
                queue.remove(entry.getKey(), value);
                continue;
            }
            result.add(
                    new PollerInfo(
                            value.info.identity(),
                            value.info.buildId(),
                            value.info.sticky(),
                            value.info.partitionKey(),
                            value.info.lastAccess()));
        }
        result.sort(
                Comparator.comparing(PollerInfo::identity)
                        .thenComparing(PollerInfo::partitionKey));
        return result;
    }

    boolean hasActivePollers(
            UUID namespaceId, String queueName, boolean sticky, Instant now) {
        for (PollerInfo poller : list(namespaceId, queueName, now)) {
            if (poller.sticky() == sticky) {
                return true;
            }
        }
        return false;
    }

    boolean hasActiveBuildPollers(
            UUID namespaceId, String queueName, String buildId, Instant now) {
        for (PollerInfo poller : list(namespaceId, queueName, now)) {
            if (!poller.sticky()
                    && buildId != null
                    && buildId.equals(poller.buildId())) {
                return true;
            }
        }
        return false;
    }
}
