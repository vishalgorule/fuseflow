package io.fuseflow.matching.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.matching.ActivityTaskRequest;
import io.fuseflow.contracts.matching.MatchingFields;
import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.contracts.matching.QueryTaskRequest;
import io.fuseflow.contracts.matching.WorkflowTaskRequest;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.contracts.model.WorkerVersioningRules;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import io.grpc.Context;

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
import java.util.Comparator;
import java.util.LinkedHashMap;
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
    public static final int DEFAULT_PARTITION_COUNT = 4;
    private static final Duration MIN_POLL_WAIT = Duration.ofMillis(200);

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
    private final int defaultPartitionCount;
    private final String nodeAddress;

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
        this(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                nodeId,
                partitionLeaseTtl,
                pollInterval,
                workflowDeliveryLease,
                activityDeliveryLease,
                pollerActiveWindow,
                alertWindow,
                maxReadyBacklogPerPartition);
    }

    public MatchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            String nodeId,
            String nodeAddress,
            Duration partitionLeaseTtl,
            Duration pollInterval,
            Duration workflowDeliveryLease,
            Duration activityDeliveryLease,
            Duration pollerActiveWindow,
            Duration alertWindow,
            long maxReadyBacklogPerPartition) {
        this(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                nodeAddress,
                partitionLeaseTtl,
                pollInterval,
                workflowDeliveryLease,
                activityDeliveryLease,
                pollerActiveWindow,
                alertWindow,
                maxReadyBacklogPerPartition,
                DEFAULT_PARTITION_COUNT);
    }

    public MatchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            String nodeId,
            String nodeAddress,
            Duration partitionLeaseTtl,
            Duration pollInterval,
            Duration workflowDeliveryLease,
            Duration activityDeliveryLease,
            Duration pollerActiveWindow,
            Duration alertWindow,
            long maxReadyBacklogPerPartition,
            int defaultPartitionCount) {
        this(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                nodeAddress,
                partitionLeaseTtl,
                pollInterval,
                workflowDeliveryLease,
                activityDeliveryLease,
                pollerActiveWindow,
                alertWindow,
                maxReadyBacklogPerPartition,
                defaultPartitionCount,
                0);
    }

    public MatchingEngine(
            TaskStore taskStore,
            MetadataStore metadataStore,
            Clock clock,
            String nodeId,
            String nodeAddress,
            Duration partitionLeaseTtl,
            Duration pollInterval,
            Duration workflowDeliveryLease,
            Duration activityDeliveryLease,
            Duration pollerActiveWindow,
            Duration alertWindow,
            long maxReadyBacklogPerPartition,
            int defaultPartitionCount,
            int maxPartitionsPerNode) {
        if (defaultPartitionCount < 1 || defaultPartitionCount > 64) {
            throw new IllegalArgumentException("defaultPartitionCount must be in range 1..64");
        }
        this.taskStore = taskStore;
        this.nodeAddress = nodeAddress == null || nodeAddress.isBlank() ? nodeId : nodeAddress;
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
        this.ownership =
                new PartitionOwnership(
                        taskStore, nodeId, this.partitionLeaseTtl, maxPartitionsPerNode);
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
        this.defaultPartitionCount = defaultPartitionCount;
    }

    private TaskQueueMetadata getOrCreateQueue(UUID namespaceId, String queueName) {
        return metadataStore.getOrCreateTaskQueue(
                namespaceId, queueName, defaultPartitionCount, clock.instant());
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

    /**
     * Returns the live peer address that owns the queue anchor partition. This node claims the
     * anchor when it is free, so all queue calls for one task queue go to one matching node.
     */
    public Optional<String> remoteQueueOwnerAddress(UUID namespaceId, String queueName) {
        String anchor = normalPartitionKey(0);
        try {
            ownership.ensureOwned(namespaceId, queueName, anchor);
            return Optional.empty();
        } catch (RuntimeException e) {
            if (!(e instanceof StoreException.Conflict)
                    && !(e instanceof StoreException.ResourceExhausted)) {
                throw e;
            }
        }
        Partition current = taskStore.getPartition(namespaceId, queueName, anchor);
        if (current == null
                || current.ownerId() == null
                || current.ownerId().equals(nodeId())
                || (current.leaseExpiresAt() != null
                        && !current.leaseExpiresAt().isAfter(clock.instant()))) {
            return Optional.empty();
        }
        return liveNodeAddress(ServiceNode.NodeRole.MATCHING, current.ownerId());
    }

    private Optional<String> liveNodeAddress(ServiceNode.NodeRole role, String peerNodeId) {
        for (ServiceNode node : metadataStore.listLiveNodes(clock.instant().minusSeconds(60))) {
            if (node.role() == role && node.nodeId().equals(peerNodeId)) {
                return Optional.of(node.address());
            }
        }
        return Optional.empty();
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
                getOrCreateQueue(request.namespaceId(), request.queueName());
        monitor.track(request.namespaceId(), request.queueName());
        checkRateLimit(request.namespaceId(), request.queueName(), metadata);
        boolean sticky = request.stickyQueueName() != null && !request.stickyQueueName().isBlank();
        int partitionIndex = partitionIndex(request.workflowId(), metadata.partitionCount());
        boolean versioned = delegateVersioning(metadata, request.buildId());
        String partitionKey =
                sticky
                        ? stickyPartitionKey(request.stickyQueueName())
                        : versioned
                                ? versionPartitionKey(request.buildId(), partitionIndex)
                                : normalPartitionKey(partitionIndex);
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
        if (request.buildId() != null && !request.buildId().isBlank()) {
            payload.put(MatchingFields.BUILD_ID, request.buildId());
        }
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
                getOrCreateQueue(request.namespaceId(), request.queueName());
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
                getOrCreateQueue(request.namespaceId(), request.queueName());
        monitor.track(request.namespaceId(), request.queueName());
        int partitionIndex = partitionIndex(request.workflowId(), metadata.partitionCount());
        String partitionKey =
                delegateVersioning(metadata, request.buildId())
                        ? versionPartitionKey(request.buildId(), partitionIndex)
                        : normalPartitionKey(partitionIndex);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(MatchingFields.NAMESPACE_ID, request.namespaceId().toString());
        payload.put(MatchingFields.WORKFLOW_ID, request.workflowId());
        payload.put(MatchingFields.RUN_ID, request.runId().toString());
        payload.put(MatchingFields.TASK_QUEUE, request.queueName());
        payload.put(MatchingFields.QUERY_ID, request.queryId());
        payload.put(MatchingFields.QUERY_TYPE, request.queryType());
        payload.put(MatchingFields.QUERY_ARGS, request.queryArgs());
        payload.put(MatchingFields.STRONG, request.strong());
        if (request.buildId() != null && !request.buildId().isBlank()) {
            payload.put(MatchingFields.BUILD_ID, request.buildId());
        }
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
                getOrCreateQueue(request.namespaceId(), request.taskQueue());
        monitor.track(request.namespaceId(), request.taskQueue());
        checkRateLimit(request.namespaceId(), request.taskQueue(), metadata);
        StickyAttributes stickyAttributes = request.stickyAttributes();
        boolean sticky = stickyAttributes != null;
        List<String> partitions =
                sticky
                        ? List.of(stickyPartitionKey(stickyAttributes.taskQueue()))
                        : pollWorkflowPartitions(
                                request.partition(),
                                request.identity(),
                                request.buildId(),
                                metadata);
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
                getOrCreateQueue(request.namespaceId(), request.taskQueue());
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
        int nextPartition = 0;
        while (true) {
            if (Context.current().isCancelled()) {
                return Optional.empty();
            }
            Instant now = clock.instant();
            String partitionKey = partitions.get(Math.floorMod(nextPartition++, partitions.size()));
            pollers.touch(namespaceId, queueName, identity, buildId, sticky, partitionKey, now);
            if (sticky) {
                stickyActivity.put(
                        new PartitionOwnership.Key(namespaceId, queueName, partitionKey), now);
            }
            Long rangeId = tryOwned(namespaceId, queueName, partitionKey);
            if (rangeId != null) {
                try {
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
            long minimumWaitNanos = Math.max(pollInterval.toNanos(), MIN_POLL_WAIT.toNanos());
            Duration waitDuration =
                    Duration.ofNanos(Math.min(remainingNanos, Math.max(1, minimumWaitNanos)));
            awaitSignal(namespaceId, queueName, partitionKey, waitDuration);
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
                getOrCreateQueue(namespaceId, queueName);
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
                    new ServiceNode(
                            nodeId(),
                            ServiceNode.NodeRole.MATCHING,
                            nodeAddress,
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

    /**
     * Scans partition ownership rows and claims free or expired partitions within capacity.
     */
    public int claimExpiredPartitions(int maxClaims) {
        if (maxClaims < 1) {
            return 0;
        }
        Instant now = clock.instant();
        Map<String, Boolean> anchorOwned = new java.util.HashMap<>();
        int claimed = 0;
        for (Partition partition : taskStore.listAllPartitions()) {
            if (claimed >= maxClaims) {
                break;
            }
            boolean free = partition.ownerId() == null;
            boolean expired =
                    partition.leaseExpiresAt() != null
                            && !partition.leaseExpiresAt().isAfter(now);
            if (!free && !expired) {
                continue;
            }
            String anchorKey = partition.namespaceId() + "|" + partition.queueName();
            boolean ownsAnchor =
                    anchorOwned.computeIfAbsent(
                            anchorKey,
                            ignored -> ownsQueueAnchor(partition.namespaceId(), partition.queueName()));
            if (!ownsAnchor) {
                continue;
            }
            try {
                ownership.ensureOwned(
                        partition.namespaceId(), partition.queueName(), partition.partitionKey());
                claimed++;
            } catch (RuntimeException ignored) {
                // Another node owns the partition or the node is at capacity.
            }
        }
        return claimed;
    }

    private boolean ownsQueueAnchor(UUID namespaceId, String queueName) {
        try {
            ownership.ensureOwned(namespaceId, queueName, normalPartitionKey(0));
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    int ownedPartitionCount() {
        return ownership.owned().size();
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

    private List<String> pollWorkflowPartitions(
            Integer requestedPartition, String identity, String buildId, TaskQueueMetadata metadata) {
        List<String> normal =
                candidatePartitions(requestedPartition, identity, metadata.partitionCount());
        if (!delegateVersioning(metadata, buildId)) {
            return normal;
        }
        List<String> combined = new ArrayList<>(normal.size() * 2);
        for (String partition : normal) {
            combined.add(partition);
            String index = partition.substring(NORMAL_PREFIX.length());
            combined.add(versionPartitionKey(buildId, Integer.parseInt(index)));
        }
        return combined;
    }

    private static boolean delegateVersioning(TaskQueueMetadata metadata, String buildId) {
        if (buildId == null || buildId.isBlank()) {
            return false;
        }
        WorkerVersioningRules rules = parseVersioning(metadata);
        return rules.enabled();
    }

    private static WorkerVersioningRules parseVersioning(TaskQueueMetadata metadata) {
        if (metadata == null || metadata.versioningJson() == null) {
            return WorkerVersioningRules.none();
        }
        try {
            return WorkerVersioningRules.parse(metadata.versioningJson());
        } catch (RuntimeException e) {
            return WorkerVersioningRules.none();
        }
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
        } catch (StoreException.Conflict | StoreException.ResourceExhausted e) {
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
    /** Lists task queue metadata for a namespace. Task queues are created lazily. */
    public List<TaskQueueMetadata> listTaskQueues(UUID namespaceId) {
        return metadataStore.listTaskQueues(namespaceId);
    }

    /** Returns one task queue row, or null when it has never been used. */
    public TaskQueueMetadata getTaskQueue(UUID namespaceId, String queueName) {
        return metadataStore.getTaskQueue(namespaceId, queueName);
    }

    public TaskQueueMetadata updateRateLimit(
            UUID namespaceId, String queueName, Integer rateLimitOpsPerSec) {
        if (rateLimitOpsPerSec != null && rateLimitOpsPerSec < 0) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "rateLimitOpsPerSec must not be negative");
        }
        Instant now = clock.instant();
        TaskQueueMetadata existing = getOrCreateQueue(namespaceId, queueName);
        return metadataStore.upsertTaskQueue(
                copyQueue(
                        existing,
                        now,
                        rateLimitOpsPerSec == null
                                ? existing.rateLimitOpsPerSec()
                                : rateLimitOpsPerSec,
                        existing.versioningJson()));
    }

    public TaskQueueMetadata updateVersioningRules(
            UUID namespaceId, String queueName, Map<String, Object> body) {
        Instant now = clock.instant();
        TaskQueueMetadata existing = getOrCreateQueue(namespaceId, queueName);
        String versioningJson =
                body == null
                        ? existing.versioningJson()
                        : WorkerVersioningRules.fromMap(body).toJson();
        return metadataStore.upsertTaskQueue(
                copyQueue(existing, now, existing.rateLimitOpsPerSec(), versioningJson));
    }

    public void deleteNamespaceData(UUID namespaceId) {
        taskStore.deleteNamespace(namespaceId);
        metadataStore.deleteTaskQueues(namespaceId);
    }

    /** Releases misplaced partitions up to the per-pass cap; target nodes claim lazily. */
    public Map<String, Object> rebalancePartitions(Map<String, Object> input) {
        Map<String, Object> safe = input == null ? Map.of() : input;
        Instant now = clock.instant();
        long heartbeatTtlMs = longValue(safe.get("heartbeatTtlMs"), 20_000L);
        int maxPartitionReleases = (int) longValue(safe.get("maxPartitionReleases"), 100L);
        List<ServiceNode> liveNodes =
                metadataStore.listLiveNodes(now.minusMillis(Math.max(0, heartbeatTtlMs)));
        List<String> matchingNodes = new ArrayList<>();
        for (ServiceNode node : liveNodes) {
            if (node.role() == ServiceNode.NodeRole.MATCHING) {
                matchingNodes.add(node.nodeId());
            }
        }
        matchingNodes.sort(Comparator.naturalOrder());
        int releasedPartitions = 0;
        if (!matchingNodes.isEmpty()) {
            List<Partition> partitions = new ArrayList<>(taskStore.listAllPartitions());
            partitions.sort(
                    Comparator.comparing((Partition p) -> p.namespaceId().toString())
                            .thenComparing(Partition::queueName)
                            .thenComparing(Partition::partitionKey));
            for (int i = 0;
                    i < partitions.size() && releasedPartitions < maxPartitionReleases;
                    i++) {
                Partition partition = partitions.get(i);
                if (partition.ownerId() == null) {
                    continue;
                }
                String target = matchingNodes.get(i % matchingNodes.size());
                if (target.equals(partition.ownerId())) {
                    continue;
                }
                try {
                    if (taskStore.releasePartition(
                            partition.namespaceId(),
                            partition.queueName(),
                            partition.partitionKey(),
                            partition.ownerId(),
                            partition.rangeId())) {
                        releasedPartitions++;
                    }
                } catch (RuntimeException e) {
                    org.slf4j.LoggerFactory.getLogger(MatchingEngine.class)
                            .warn(
                                    "Failed to release partition {}/{} during rebalance",
                                    partition.queueName(),
                                    partition.partitionKey(),
                                    e);
                }
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("nowEpochMs", now.toEpochMilli());
        result.put("releasedPartitions", releasedPartitions);
        result.put("liveMatchingNodes", matchingNodes.size());
        return result;
    }

    private static TaskQueueMetadata copyQueue(
            TaskQueueMetadata existing, Instant now, Integer rateLimit, String versioningJson) {
        return TaskQueueMetadata.builder()
                .namespaceId(existing.namespaceId())
                .name(existing.name())
                .partitionCount(existing.partitionCount())
                .rateLimitOpsPerSec(rateLimit)
                .versioningJson(versioningJson)
                .createdAt(existing.createdAt())
                .lastUsedAt(now)
                .build();
    }

    private static long longValue(Object value, long fallback) {
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

}
