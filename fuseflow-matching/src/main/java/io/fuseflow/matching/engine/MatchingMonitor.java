package io.fuseflow.matching.engine;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Tracks queues with ready backlog and no active poller, and raises an alert after the configured
 * window.
 */
final class MatchingMonitor {

    private static final Logger log = LoggerFactory.getLogger(MatchingMonitor.class);

    private record QueueKey(UUID namespaceId, String queueName) {
    }

    private final TaskStore taskStore;
    private final MetadataStore metadataStore;
    private final PollerRegistry pollers;
    private final MatchingMetrics metrics;
    private final Duration alertWindow;

    private final Set<QueueKey> tracked = new HashSet<>();
    private final Map<QueueKey, Instant> noPollerSince = new LinkedHashMap<>();
    private final Set<QueueKey> alerted = new HashSet<>();

    MatchingMonitor(
            TaskStore taskStore,
            MetadataStore metadataStore,
            PollerRegistry pollers,
            MatchingMetrics metrics,
            Duration alertWindow) {
        this.taskStore = taskStore;
        this.metadataStore = metadataStore;
        this.pollers = pollers;
        this.metrics = metrics;
        this.alertWindow = alertWindow;
    }

    synchronized void track(UUID namespaceId, String queueName) {
        tracked.add(new QueueKey(namespaceId, queueName));
    }

    /** Loads all known queues so alerts still work after a matching node restart. */
    synchronized void discoverAll() {
        for (Namespace namespace : metadataStore.listNamespaces()) {
            for (TaskQueueMetadata queue :
                    metadataStore.listTaskQueues(namespace.namespaceId())) {
                tracked.add(new QueueKey(namespace.namespaceId(), queue.name()));
            }
        }
    }

    synchronized boolean checkAll(Instant now) {
        boolean any = false;
        for (QueueKey key : List.copyOf(tracked)) {
            any |= evaluate(key, now);
        }
        return any;
    }

    synchronized boolean evaluate(UUID namespaceId, String queueName, Instant now) {
        QueueKey key = new QueueKey(namespaceId, queueName);
        tracked.add(key);
        return evaluate(key, now);
    }

    private boolean evaluate(QueueKey key, Instant now) {
        TaskQueueMetadata metadata = metadataStore.getTaskQueue(key.namespaceId(), key.queueName());
        if (metadata == null) {
            return false;
        }
        long normalReady =
                normalReadyBacklog(
                        key.namespaceId(), key.queueName(), metadata.partitionCount());
        long stickyReady = stickyReadyBacklog(key.namespaceId(), key.queueName());
        long ready = normalReady + stickyReady;
        boolean normalHasPollers =
                pollers.hasActivePollers(
                        key.namespaceId(), key.queueName(), false, now);
        boolean stickyHasPollers =
                pollers.hasActivePollers(
                        key.namespaceId(), key.queueName(), true, now);
        boolean uncovered =
                (normalReady > 0 && !normalHasPollers)
                        || (stickyReady > 0 && !stickyHasPollers);
        List<String> uncoveredBuilds = new java.util.ArrayList<>();
        long versionReady = 0;
        for (Partition partition : taskStore.listPartitions(key.namespaceId(), key.queueName())) {
            if (!partition.partitionKey().startsWith(MatchingEngine.VERSION_PREFIX)) {
                continue;
            }
            BacklogStats stats =
                    taskStore.backlogStats(
                            key.namespaceId(), key.queueName(), partition.partitionKey());
            if (stats.readyCount() <= 0) {
                continue;
            }
            versionReady += stats.readyCount();
            String buildId = versionBuildId(partition.partitionKey());
            if (buildId == null
                    || !pollers.hasActiveBuildPollers(
                            key.namespaceId(), key.queueName(), buildId, now)) {
                uncovered = true;
                if (buildId != null) {
                    uncoveredBuilds.add(buildId);
                }
            }
        }
        ready += versionReady;
        if (ready <= 0 || !uncovered) {
            noPollerSince.remove(key);
            alerted.remove(key);
            return false;
        }
        Instant first = noPollerSince.putIfAbsent(key, now);
        Instant since = first == null ? now : first;
        if (now.isBefore(since.plus(alertWindow))) {
            return false;
        }
        if (alerted.add(key)) {
            metrics.increment("no_poller_alerts");
            log.warn(
                    "Task queue has ready backlog and no pollers: runbook=docs/runbooks.md#task-queue-with-no-poller"
                            + " namespace={} queue={} ready={} uncoveredBuilds={} since={}",
                    key.namespaceId(),
                    key.queueName(),
                    ready,
                    uncoveredBuilds,
                    since);
        }
        return true;
    }

    synchronized boolean alertActive(UUID namespaceId, String queueName, Instant now) {
        return alerted.contains(new QueueKey(namespaceId, queueName))
                || evaluate(namespaceId, queueName, now);
    }

    synchronized List<String> activeAlerts() {
        return alerted.stream().map(key -> key.namespaceId() + "/" + key.queueName()).sorted().toList();
    }

    private long normalReadyBacklog(UUID namespaceId, String queueName, int partitionCount) {
        long ready = 0;
        for (int i = 0; i < partitionCount; i++) {
            BacklogStats stats =
                    taskStore.backlogStats(
                            namespaceId,
                            queueName,
                            MatchingEngine.normalPartitionKey(i));
            ready += stats.readyCount();
        }
        return ready;
    }

    private static String versionBuildId(String partitionKey) {
        int end = partitionKey.lastIndexOf(':');
        if (end <= MatchingEngine.VERSION_PREFIX.length()) {
            return null;
        }
        return partitionKey.substring(MatchingEngine.VERSION_PREFIX.length(), end);
    }

    private long stickyReadyBacklog(UUID namespaceId, String queueName) {
        long ready = 0;
        for (Partition partition : taskStore.listPartitions(namespaceId, queueName)) {
            if (partition.partitionKey().startsWith(MatchingEngine.STICKY_PREFIX)) {
                BacklogStats stats =
                        taskStore.backlogStats(
                                namespaceId, queueName, partition.partitionKey());
                ready += stats.readyCount();
            }
        }
        return ready;
    }
}
