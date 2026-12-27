package io.fuseflow.matching.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.matching.ActivityTaskRequest;
import io.fuseflow.history.matching.MatchingFields;
import io.fuseflow.history.matching.MatchingStub;
import io.fuseflow.history.matching.QueryTaskRequest;
import io.fuseflow.history.matching.WorkflowTaskRequest;
import io.fuseflow.history.model.PollActivityTaskRequest;
import io.fuseflow.history.model.PollWorkflowTaskRequest;
import io.fuseflow.history.model.StickyAttributes;
import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Matching service core. Owns task queue partitions with leases, keeps durable backlog through the
 * TaskStore, long-polls, dispatches with delivery leases, applies rate limits, and tracks pollers.
 */
public final class MatchingEngine implements MatchingStub {

    public static final String NORMAL_PREFIX = "normal:";
    public static final String VERSION_PREFIX = "version:";
    public static final String STICKY_PREFIX = "sticky:";

    public static final Duration MAX_LONG_POLL = Duration.ofSeconds(20);
    public static final Duration DEFAULT_POLLER_ACTIVE_WINDOW = Duration.ofSeconds(30);
    public static final Duration DEFAULT_ALERT_WINDOW = Duration.ofSeconds(60);
    public static final Duration DEFAULT_STICKY_IDLE_EXPIRY = Duration.ofMinutes(10);
    public static final long MAX_READY_BACKLOG_PER_PARTITION = 100_000;

    private final TaskStore taskStore;
    private final MetadataStore metadataStore;
    private final Clock clock;
    private final Duration partitionLeaseTtl;
    private final Duration pollInterval;
    private final Duration workflowDeliveryLease;
    private final Duration activityDeliveryLease;
    private final PartitionOwnership ownership;
    private final PollerRegistry pollers;
    private final RateLimiter rateLimiter;
    private final MatchingMetrics metrics;
    private final MatchingMonitor monitor;
    private final long maxReadyBacklogPerPartition;

    private final Map<PartitionOwnership.Key, Instant> stickyActivity = new ConcurrentHashMap<>();
    private final Map<String, Object> waitLocks = new ConcurrentHashMap<>();

    public MatchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            String nodeId,
            Duration partitionLeaseTtl) {
        this(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                partitionLeaseTtl,
                Duration.ofMillis(50),
                Duration.ofSeconds(15),
                Duration.ofSeconds(305),
                DEFAULT_POLLER_ACTIVE_WINDOW,
                DEFAULT_ALERT_WINDOW);
    }

    public MatchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            String nodeId,
            Duration partitionLeaseTtl,
            Duration pollInterval,
            Duration workflowDeliveryLease,
            Duration activityDeliveryLease,
            Duration pollerActiveWindow,
            Duration alertWindow) {
        this(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                partitionLeaseTtl,
                pollInterval,
                workflowDeliveryLease,
                activityDeliveryLease,
                pollerActiveWindow,
                alertWindow,
                MAX_READY_BACKLOG_PER_PARTITION);
    }

    public MatchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            String nodeId,
            Duration partitionLeaseTtl,
            Duration pollInterval,
            Duration workflowDeliveryLease,
            Duration activityDeliveryLease,
            Duration pollerActiveWindow,
            Duration alertWindow,
            long maxReadyBacklogPerPartition) {
        this.taskStore = taskStore;
        this.metadataStore = metadataStore;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        this.partitionLeaseTtl =
                partitionLeaseTtl == null || partitionLeaseTtl.isZero()
                        ? Duration.ofSeconds(20)
                        : partitionLeaseTtl;
        this.pollInterval = pollInterval == null ? Duration.ofMillis(50) : pollInterval;
        this.workflowDeliveryLease =
                workflowDeliveryLease == null
                        ? Duration.ofSeconds(15)
                        : workflowDeliveryLease;
        this.activityDeliveryLease =
                activityDeliveryLease == null
                        ? Duration.ofSeconds(305)
                        : activityDeliveryLease;
        this.ownership = new PartitionOwnership(taskStore, nodeId, this.partitionLeaseTtl);
        this.pollers = new PollerRegistry(pollerActiveWindow);
        this.rateLimiter = new RateLimiter();
        this.metrics = new MatchingMetrics();
        this.monitor =
                new MatchingMonitor(
                        taskStore, metadataStore, pollers, metrics, alertWindow);
        this.maxReadyBacklogPerPartition =
                maxReadyBacklogPerPartition <= 0
                        ? MAX_READY_BACKLOG_PER_PARTITION
                        : maxReadyBacklogPerPartition;
    }

    public static String normalPartitionKey(int index) {
        return NORMAL_PREFIX + index;
    }

    public static String stickyPartitionKey(String stickyQueueName) {
        return STICKY_PREFIX + stickyQueueName;
    }

    public static String versionPartitionKey(String buildId, int index) {
        return VERSION_PREFIX + buildId + ":" + index;
    }

    public static UUID workflowTaskId(UUID runId, long scheduledEventId, int attempt) {
        return UUID.nameUUIDFromBytes(
                ("workflow-task:" + runId + ":" + scheduledEventId + ":" + attempt)
                        .getBytes(StandardCharsets.UTF_8));
    }

    public static UUID activityTaskId(UUID runId, long scheduledEventId, int attempt) {
        return UUID.nameUUIDFromBytes(
                ("activity-task:" + runId + ":" + scheduledEventId + ":" + attempt)
                        .getBytes(StandardCharsets.UTF_8));
    }

    /** Matching node id that owns this engine's partitions. */
    public String nodeId() {
        return ownership.ownerId();
    }

    public Clock clock() {
        return clock;
    }

    public TaskStore taskStore() {
        return taskStore;
    }

    public MetadataStore metadataStore() {
        return metadataStore;
    }

    PartitionOwnership ownership() {
        return ownership;
    }

    MatchingMonitor monitor() {
        return monitor;
    }

    MatchingMetrics metrics() {
        return metrics;
    }

    @Override
    public void enqueueWorkflowTask(WorkflowTaskRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Workflow task request is required");
        }
        requireText(request.queueName(), "taskQueue");
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(
                        request.namespaceId(), request.queueName(), clock.instant());
        monitor.track(request.namespaceId(), request.queueName());
        checkRateLimit(request.namespaceId(), request.queueName(), metadata);
        boolean sticky = request.stickyQueueName() != null && !request.stickyQueueName().isBlank();
        String partitionKey =
                sticky
                        ? stickyPartitionKey(request.stickyQueueName())
                        : normalPartitionKey(
                                partitionIndex(
                                        request.workflowId(), metadata.partitionCount()));
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(MatchingFields.NAMESPACE_ID, request.namespaceId().toString());
        payload.put(MatchingFields.WORKFLOW_ID, request.workflowId());
        payload.put(MatchingFields.RUN_ID, request.runId().toString());
        payload.put(MatchingFields.TASK_QUEUE, request.queueName());
        payload.put(MatchingFields.SCHEDULED_EVENT_ID, request.scheduledEventId());
        payload.put(MatchingFields.ATTEMPT, request.attempt());
        payload.put(MatchingFields.STICKY_QUEUE_NAME, request.stickyQueueName());
        payload.put(
                MatchingFields.STICKY_SCHEDULE_TO_START_TIMEOUT_MS,
                request.stickyScheduleToStartTimeoutMs());
        payload.put(MatchingFields.PREVIOUS_STARTED_EVENT_ID, request.previousStartedEventId());
        payload.put(MatchingFields.WORKFLOW_TASK_TIMEOUT_MS, request.workflowTaskTimeoutMs());
        payload.put(
                MatchingFields.DELIVERY_LEASE_MS,
                deliveryLeaseMs(request.workflowTaskTimeoutMs(), workflowDeliveryLease));
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey(partitionKey)
                        .taskId(workflowTaskId(request.runId(), request.scheduledEventId(), request.attempt()))
                        .kind(MatchingTaskKind.WORKFLOW)
                        .routingKey(request.workflowId())
                        .payloadJson(Json.write(payload))
                        .createdAt(clock.instant())
                        .build();
        enqueue(task);
        metrics.increment("workflow_tasks_enqueued");
    }

    @Override
    public void enqueueActivityTask(ActivityTaskRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Activity task request is required");
        }
        requireText(request.queueName(), "taskQueue");
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(
                        request.namespaceId(), request.queueName(), clock.instant());
        monitor.track(request.namespaceId(), request.queueName());
        checkRateLimit(request.namespaceId(), request.queueName(), metadata);
        String routingKey = request.runId() + "/" + request.activityId();
        String partitionKey =
                normalPartitionKey(partitionIndex(routingKey, metadata.partitionCount()));
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(MatchingFields.NAMESPACE_ID, request.namespaceId().toString());
        payload.put(MatchingFields.WORKFLOW_ID, request.workflowId());
        payload.put(MatchingFields.RUN_ID, request.runId().toString());
        payload.put(MatchingFields.WORKFLOW_TYPE, request.workflowType());
        payload.put(MatchingFields.TASK_QUEUE, request.queueName());
        payload.put(MatchingFields.ACTIVITY_ID, request.activityId());
        payload.put(MatchingFields.ACTIVITY_TYPE, request.activityType());
        payload.put(MatchingFields.INPUT, request.input());
        payload.put(MatchingFields.SCHEDULED_EVENT_ID, request.scheduledEventId());
        payload.put(MatchingFields.ATTEMPT, request.attempt());
        payload.put(MatchingFields.START_TO_CLOSE_TIMEOUT_MS, request.startToCloseTimeoutMs());
        payload.put(MatchingFields.SCHEDULE_TO_CLOSE_TIMEOUT_MS, request.scheduleToCloseTimeoutMs());
        payload.put(MatchingFields.SCHEDULE_TO_START_TIMEOUT_MS, request.scheduleToStartTimeoutMs());
        payload.put(MatchingFields.HEARTBEAT_TIMEOUT_MS, request.heartbeatTimeoutMs());
        payload.put(MatchingFields.RETRY_POLICY_JSON, request.retryPolicyJson());
        payload.put(MatchingFields.IDEMPOTENCY_KEY, request.idempotencyKey());
        payload.put(
                MatchingFields.DELIVERY_LEASE_MS,
                deliveryLeaseMs(request.startToCloseTimeoutMs(), activityDeliveryLease));
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey(partitionKey)
                        .taskId(activityTaskId(request.runId(), request.scheduledEventId(), request.attempt()))
                        .kind(MatchingTaskKind.ACTIVITY)
                        .routingKey(routingKey)
                        .payloadJson(Json.write(payload))
                        .createdAt(clock.instant())
                        .build();
        enqueue(task);
        metrics.increment("activity_tasks_enqueued");
    }

    @Override
    public void enqueueQueryTask(QueryTaskRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Query task request is required");
        }
        requireText(request.queueName(), "taskQueue");
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(
                        request.namespaceId(), request.queueName(), clock.instant());
        monitor.track(request.namespaceId(), request.queueName());
        String partitionKey =
                normalPartitionKey(
                        partitionIndex(request.workflowId(), metadata.partitionCount()));
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(MatchingFields.NAMESPACE_ID, request.namespaceId().toString());
        payload.put(MatchingFields.WORKFLOW_ID, request.workflowId());
        payload.put(MatchingFields.RUN_ID, request.runId().toString());
        payload.put(MatchingFields.TASK_QUEUE, request.queueName());
        payload.put(MatchingFields.QUERY_ID, request.queryId());
        payload.put(MatchingFields.QUERY_TYPE, request.queryType());
        payload.put(MatchingFields.QUERY_ARGS, request.queryArgs());
        payload.put(MatchingFields.STRONG, request.strong());
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey(partitionKey)
                        .taskId(UUID.randomUUID())
                        .kind(MatchingTaskKind.QUERY)
                        .routingKey(request.workflowId())
                        .payloadJson(Json.write(payload))
                        .createdAt(clock.instant())
                        .build();
        enqueue(task);
        metrics.increment("query_tasks_enqueued");
    }

    private void enqueue(MatchingTask task) {
        for (int attempt = 0; attempt < 2; attempt++) {
            long rangeId;
            try {
                rangeId =
                        ownership.ensureOwned(
                                task.namespaceId(), task.queueName(), task.partitionKey());
            } catch (StoreException.Conflict e) {
                throw new StoreException.Conflict(
                        "Matching partition is owned by another node: "
                                + task.queueName()
                                + "/"
                                + task.partitionKey());
            }
            try {
                BacklogStats stats =
                        taskStore.backlogStats(
                                task.namespaceId(), task.queueName(), task.partitionKey());
                if (stats.readyCount() >= maxReadyBacklogPerPartition) {
                    throw new StoreException.ResourceExhausted(
                            "Task queue partition backlog cap reached: "
                                    + task.queueName()
                                    + "/"
                                    + task.partitionKey());
                }
                taskStore.enqueue(task, rangeId);
                trackSticky(task);
                signal(task.namespaceId(), task.queueName(), task.partitionKey());
                return;
            } catch (StoreException.Fenced e) {
                ownership.drop(task.namespaceId(), task.queueName(), task.partitionKey());
            }
        }
        throw new StoreException.Conflict(
                "Could not enqueue task on " + task.queueName() + "/" + task.partitionKey());
    }

    @Override
    public Optional<MatchingTask> pollWorkflowTask(PollWorkflowTaskRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Workflow poll request is required");
        }
        requireText(request.taskQueue(), "taskQueue");
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(
                        request.namespaceId(), request.taskQueue(), clock.instant());
        monitor.track(request.namespaceId(), request.taskQueue());
        checkRateLimit(request.namespaceId(), request.taskQueue(), metadata);
        StickyAttributes stickyAttributes = request.stickyAttributes();
        boolean sticky = stickyAttributes != null;
        List<String> partitions =
                sticky
                        ? List.of(stickyPartitionKey(stickyAttributes.taskQueue()))
                        : candidatePartitions(
                                request.partition(),
                                request.identity(),
                                metadata.partitionCount());
        Set<MatchingTaskKind> kinds;
        if (sticky) {
            kinds = Set.of(MatchingTaskKind.WORKFLOW);
        } else if (request.queryOnly()) {
            kinds = Set.of(MatchingTaskKind.QUERY);
        } else {
            kinds = Set.of(MatchingTaskKind.WORKFLOW, MatchingTaskKind.QUERY);
        }
        return poll(
                kinds,
                request.namespaceId(),
                request.taskQueue(),
                partitions,
                request.identity(),
                request.buildId(),
                sticky,
                request.timeout());
    }

    @Override
    public Optional<MatchingTask> pollActivityTask(PollActivityTaskRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Activity poll request is required");
        }
        requireText(request.taskQueue(), "taskQueue");
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(
                        request.namespaceId(), request.taskQueue(), clock.instant());
        monitor.track(request.namespaceId(), request.taskQueue());
        checkRateLimit(request.namespaceId(), request.taskQueue(), metadata);
        List<String> partitions =
                candidatePartitions(
                        request.partition(), request.identity(), metadata.partitionCount());
        return poll(
                Set.of(MatchingTaskKind.ACTIVITY),
                request.namespaceId(),
                request.taskQueue(),
                partitions,
                request.identity(),
                request.buildId(),
                false,
                request.timeout());
    }

    private Optional<MatchingTask> poll(
            Set<MatchingTaskKind> kinds,
            UUID namespaceId,
            String queueName,
            List<String> partitions,
            String identity,
            String buildId,
            boolean sticky,
            Duration timeout) {
        Duration effectiveTimeout = timeout == null ? Duration.ZERO : timeout;
        if (effectiveTimeout.compareTo(MAX_LONG_POLL) > 0) {
            effectiveTimeout = MAX_LONG_POLL;
        }
        long deadline = System.nanoTime() + effectiveTimeout.toNanos();
        Duration deliveryLease =
                kinds.size() == 1 && kinds.contains(MatchingTaskKind.ACTIVITY)
                        ? activityDeliveryLease
                        : workflowDeliveryLease;
        while (true) {
            Instant now = clock.instant();
            for (String partitionKey : partitions) {
                pollers.touch(
                        namespaceId, queueName, identity, buildId, sticky, partitionKey, now);
                if (sticky) {
                    stickyActivity.put(
                            new PartitionOwnership.Key(namespaceId, queueName, partitionKey), now);
                }
                Long rangeId = tryOwned(namespaceId, queueName, partitionKey);
                if (rangeId == null) {
                    continue;
                }
                try {
                    taskStore.expireDispatched(
                            namespaceId, queueName, partitionKey, rangeId, now);
                    List<MatchingTask> tasks =
                            taskStore.pollAny(
                                    namespaceId,
                                    queueName,
                                    partitionKey,
                                    rangeId,
                                    kinds,
                                    1,
                                    deliveryLease);
                    if (!tasks.isEmpty()) {
                        MatchingTask task = tasks.get(0);
                        pollers.touch(
                                namespaceId,
                                queueName,
                                identity,
                                buildId,
                                sticky,
                                partitionKey,
                                clock.instant());
                        trackSticky(task);
                        metrics.increment(
                                task.kind() == MatchingTaskKind.ACTIVITY
                                        ? "activity_tasks_dispatched"
                                        : task.kind() == MatchingTaskKind.QUERY
                                                ? "query_tasks_dispatched"
                                                : "workflow_tasks_dispatched");
                        return Optional.of(task);
                    }
                } catch (StoreException.Fenced e) {
                    ownership.drop(namespaceId, queueName, partitionKey);
                } catch (StoreException.ResourceExhausted e) {
                    throw e;
                }
            }
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0) {
                return Optional.empty();
            }
            Duration waitDuration =
                    Duration.ofNanos(
                            Math.min(
                                    remainingNanos,
                                    Math.max(1, pollInterval.toNanos())));
            awaitSignal(namespaceId, queueName, partitions.get(0), waitDuration);
        }
    }

    @Override
    public void ack(MatchingTask task) {
        if (task == null) {
            return;
        }
        Long rangeId = tryOwned(task.namespaceId(), task.queueName(), task.partitionKey());
        if (rangeId == null) {
            return;
        }
        try {
            taskStore.ack(
                    task.namespaceId(),
                    task.queueName(),
                    task.partitionKey(),
                    task.taskId(),
                    rangeId);
            metrics.increment("tasks_acked");
        } catch (StoreException.Fenced e) {
            ownership.drop(task.namespaceId(), task.queueName(), task.partitionKey());
        }
    }

    @Override
    public TaskQueueDescription describe(UUID namespaceId, String queueName) {
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(namespaceId, queueName, clock.instant());
        monitor.track(namespaceId, queueName);
        Instant now = clock.instant();
        long ready = 0;
        long dispatched = 0;
        Instant oldest = null;
        Set<String> partitions = new HashSet<>();
        for (int i = 0; i < metadata.partitionCount(); i++) {
            partitions.add(normalPartitionKey(i));
        }
        for (Partition partition : taskStore.listPartitions(namespaceId, queueName)) {
            partitions.add(partition.partitionKey());
        }
        for (String partitionKey : partitions) {
            BacklogStats stats = taskStore.backlogStats(namespaceId, queueName, partitionKey);
            ready += stats.readyCount();
            dispatched += stats.dispatchedCount();
            if (stats.oldestReadyAt() != null
                    && (oldest == null || stats.oldestReadyAt().isBefore(oldest))) {
                oldest = stats.oldestReadyAt();
            }
        }
        List<TaskQueueDescription.PollerInfo> activePollers =
                pollers.list(namespaceId, queueName, now);
        boolean alert = monitor.alertActive(namespaceId, queueName, now);
        return new TaskQueueDescription(
                namespaceId,
                metadata.name(),
                metadata.partitionCount(),
                metadata.rateLimitOpsPerSec(),
                metadata.versioningJson(),
                ready,
                dispatched,
                activePollers,
                oldest,
                alert);
    }

    /**
     * Heartbeats this matching node in the service membership table.
     */
    public void heartbeatNode() {
        try {
            metadataStore.upsertNode(
                    new io.fuseflow.persistence.spi.model.ServiceNode(
                            nodeId(),
                            io.fuseflow.persistence.spi.model.ServiceNode.NodeRole.MATCHING,
                            nodeId(),
                            clock.instant(),
                            null));
        } catch (RuntimeException e) {
            org.slf4j.LoggerFactory.getLogger(MatchingEngine.class)
                    .warn("Matching node heartbeat failed", e);
        }
    }

    void renewOwned() {
        ownership.renewAll();
    }

    void tick(Instant now) {
        ownership.expireAll(now);
        monitor.checkAll(now);
        cleanupIdleSticky(now);
    }

    void cleanupIdleSticky(Instant now) {
        Instant cutoff = now.minus(DEFAULT_STICKY_IDLE_EXPIRY);
        for (Map.Entry<PartitionOwnership.Key, Instant> entry :
                Map.copyOf(stickyActivity).entrySet()) {
            if (entry.getValue().isAfter(cutoff)) {
                continue;
            }
            PartitionOwnership.Key key = entry.getKey();
            Long rangeId = tryOwned(key.namespaceId(), key.queueName(), key.partitionKey());
            if (rangeId == null) {
                continue;
            }
            try {
                if (taskStore.deletePartition(
                        key.namespaceId(), key.queueName(), key.partitionKey(), rangeId)) {
                    stickyActivity.remove(key);
                    ownership.drop(key);
                    metrics.increment("sticky_partitions_expired");
                }
            } catch (StoreException.Fenced e) {
                ownership.drop(key);
            }
        }
    }

    int partitionIndex(String routingKey, int partitionCount) {
        return Math.floorMod(routingKey == null ? 0 : routingKey.hashCode(), partitionCount);
    }

    private List<String> candidatePartitions(
            Integer requestedPartition, String identity, int partitionCount) {
        if (requestedPartition != null) {
            if (requestedPartition < 0 || requestedPartition >= partitionCount) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT,
                        "Partition must be in range 0.." + (partitionCount - 1));
            }
            return List.of(normalPartitionKey(requestedPartition));
        }
        int start =
                (int) partitionIndex(identity == null ? "" : identity, partitionCount);
        List<String> result = new ArrayList<>(partitionCount);
        for (int i = 0; i < partitionCount; i++) {
            result.add(normalPartitionKey((start + i) % partitionCount));
        }
        return result;
    }

    private Long tryOwned(UUID namespaceId, String queueName, String partitionKey) {
        try {
            return ownership.ensureOwned(namespaceId, queueName, partitionKey);
        } catch (StoreException.Conflict e) {
            return null;
        }
    }

    private void checkRateLimit(UUID namespaceId, String queueName, TaskQueueMetadata metadata) {
        int queueLimit =
                metadata == null || metadata.rateLimitOpsPerSec() == null
                        ? 0
                        : metadata.rateLimitOpsPerSec();
        int namespaceLimit = 0;
        Namespace namespace = metadataStore.getNamespace(namespaceId);
        if (namespace != null && namespace.taskQueueRateLimitOps() > 0) {
            namespaceLimit = namespace.taskQueueRateLimitOps();
        }
        long second = clock.instant().getEpochSecond();
        if (namespaceLimit > 0) {
            rateLimiter.acquire("namespace:" + namespaceId, namespaceLimit, second);
        }
        if (queueLimit > 0) {
            rateLimiter.acquire(namespaceId + "/" + queueName, queueLimit, second);
        }
    }

    private void trackSticky(MatchingTask task) {
        if (task.partitionKey() != null && task.partitionKey().startsWith(STICKY_PREFIX)) {
            stickyActivity.put(
                    new PartitionOwnership.Key(
                            task.namespaceId(), task.queueName(), task.partitionKey()),
                    clock.instant());
        }
    }

    private static long deliveryLeaseMs(long timeoutMs, Duration fallback) {
        long lease = timeoutMs > 0 ? timeoutMs + 5_000 : fallback.toMillis();
        return Math.max(1_000, lease);
    }

    private void signal(UUID namespaceId, String queueName, String partitionKey) {
        Object lock = waitLocks.computeIfAbsent(lockKey(namespaceId, queueName, partitionKey), ignored -> new Object());
        synchronized (lock) {
            lock.notifyAll();
        }
    }

    private void awaitSignal(
            UUID namespaceId, String queueName, String partitionKey, Duration waitDuration) {
        Object lock = waitLocks.computeIfAbsent(lockKey(namespaceId, queueName, partitionKey), ignored -> new Object());
        long millis = waitDuration.toMillis();
        int nanos = waitDuration.minusMillis(millis).getNano();
        synchronized (lock) {
            try {
                lock.wait(Math.max(1, millis), Math.min(nanos, 999_999));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static String lockKey(UUID namespaceId, String queueName, String partitionKey) {
        return namespaceId + "|" + queueName + "|" + partitionKey;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Missing required field: " + field);
        }
    }
}
