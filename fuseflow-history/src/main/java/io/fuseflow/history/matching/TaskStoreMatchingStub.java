package io.fuseflow.history.matching;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Single-node matching stub backed by the durable task store. It uses separate partition keys for
 * workflow and activity tasks because the M1 task store poll has no kind filter. M3 matching
 * replaces the partition layout with the documented normal/version/sticky partitions.
 */
public final class TaskStoreMatchingStub implements MatchingStub {

    private static final Duration DELIVERY_LEASE = Duration.ofSeconds(30);
    private static final long POLL_INTERVAL_MILLIS = 25;
    private static final String WORKFLOW_PARTITION_PREFIX = "normal:wf:";
    private static final String ACTIVITY_PARTITION_PREFIX = "normal:act:";

    private final TaskStore taskStore;
    private final MetadataStore metadataStore;
    private final Clock clock;

    public TaskStoreMatchingStub(TaskStore taskStore, MetadataStore metadataStore) {
        this(taskStore, metadataStore, Clock.systemUTC());
    }

    public TaskStoreMatchingStub(TaskStore taskStore, MetadataStore metadataStore, Clock clock) {
        this.taskStore = taskStore;
        this.metadataStore = metadataStore;
        this.clock = clock;
    }

    public static String workflowPartitionKey(int index) {
        return WORKFLOW_PARTITION_PREFIX + index;
    }

    public static String activityPartitionKey(int index) {
        return ACTIVITY_PARTITION_PREFIX + index;
    }

    private static String partitionFor(String prefix, String routingKey, int partitionCount) {
        int index = Math.floorMod(routingKey.hashCode(), partitionCount);
        return prefix + index;
    }

    private static UUID workflowTaskId(UUID runId, long scheduledEventId, int attempt) {
        return UUID.nameUUIDFromBytes(
                ("workflow-task:" + runId + ":" + scheduledEventId + ":" + attempt)
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static UUID activityTaskId(UUID runId, long scheduledEventId, int attempt) {
        return UUID.nameUUIDFromBytes(
                ("activity-task:" + runId + ":" + scheduledEventId + ":" + attempt)
                        .getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void enqueueWorkflowTask(WorkflowTaskRequest request) {
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(
                        request.namespaceId(), request.queueName(), clock.instant());
        String partitionKey =
                partitionFor(
                        WORKFLOW_PARTITION_PREFIX, request.workflowId(), metadata.partitionCount());
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(MatchingFields.NAMESPACE_ID, request.namespaceId().toString());
        payload.put(MatchingFields.WORKFLOW_ID, request.workflowId());
        payload.put(MatchingFields.RUN_ID, request.runId().toString());
        payload.put(MatchingFields.TASK_QUEUE, request.queueName());
        payload.put(MatchingFields.SCHEDULED_EVENT_ID, request.scheduledEventId());
        payload.put(MatchingFields.ATTEMPT, request.attempt());
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey(partitionKey)
                        .taskId(
                                workflowTaskId(
                                        request.runId(), request.scheduledEventId(), request.attempt()))
                        .kind(MatchingTaskKind.WORKFLOW)
                        .routingKey(request.workflowId())
                        .payloadJson(Json.write(payload))
                        .createdAt(clock.instant())
                        .build();
        taskStore.enqueue(task);
    }

    @Override
    public void enqueueActivityTask(ActivityTaskRequest request) {
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(
                        request.namespaceId(), request.queueName(), clock.instant());
        String routingKey = request.runId() + "/" + request.activityId();
        String partitionKey =
                partitionFor(ACTIVITY_PARTITION_PREFIX, routingKey, metadata.partitionCount());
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
        payload.put(MatchingFields.HEARTBEAT_TIMEOUT_MS, request.heartbeatTimeoutMs());
        payload.put(MatchingFields.RETRY_POLICY_JSON, request.retryPolicyJson());
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey(partitionKey)
                        .taskId(
                                activityTaskId(
                                        request.runId(), request.scheduledEventId(), request.attempt()))
                        .kind(MatchingTaskKind.ACTIVITY)
                        .routingKey(routingKey)
                        .payloadJson(Json.write(payload))
                        .createdAt(clock.instant())
                        .build();
        taskStore.enqueue(task);
    }

    private Optional<MatchingTask> poll(
            UUID namespaceId, String queueName, MatchingTaskKind kind, String keyPrefix, Duration timeout) {
        TaskQueueMetadata metadata =
                metadataStore.getOrCreateTaskQueue(namespaceId, queueName, clock.instant());
        int partitionCount = metadata.partitionCount();
        long deadline =
                System.nanoTime()
                        + Math.max(0, timeout == null ? 0 : timeout.toMillis()) * 1_000_000L;
        while (true) {
            for (int i = 0; i < partitionCount; i++) {
                String partitionKey = keyPrefix + i;
                var tasks = taskStore.poll(namespaceId, queueName, partitionKey, 1, DELIVERY_LEASE);
                for (MatchingTask task : tasks) {
                    if (task.kind() == kind) {
                        return Optional.of(task);
                    }
                }
            }
            if (System.nanoTime() >= deadline) {
                return Optional.empty();
            }
            try {
                Thread.sleep(POLL_INTERVAL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Optional.empty();
            }
        }
    }

    @Override
    public Optional<MatchingTask> pollWorkflowTask(
            UUID namespaceId, String queueName, Duration timeout) {
        return poll(
                namespaceId,
                queueName,
                MatchingTaskKind.WORKFLOW,
                WORKFLOW_PARTITION_PREFIX,
                timeout);
    }

    @Override
    public Optional<MatchingTask> pollActivityTask(
            UUID namespaceId, String queueName, Duration timeout) {
        return poll(
                namespaceId,
                queueName,
                MatchingTaskKind.ACTIVITY,
                ACTIVITY_PARTITION_PREFIX,
                timeout);
    }

    @Override
    public void ack(MatchingTask task) {
        taskStore.ack(task.namespaceId(), task.queueName(), task.partitionKey(), task.taskId());
    }

    @Override
    public TaskQueueDescription describe(UUID namespaceId, String queueName) {
        TaskQueueMetadata metadata = metadataStore.getTaskQueue(namespaceId, queueName);
        if (metadata == null) {
            throw new HistoryException(Code.NOT_FOUND, "Task queue not found: " + queueName);
        }
        long ready = 0;
        long dispatched = 0;
        for (int i = 0; i < metadata.partitionCount(); i++) {
            for (String partitionKey :
                    new String[]{workflowPartitionKey(i), activityPartitionKey(i)}) {
                BacklogStats stats = taskStore.backlogStats(namespaceId, queueName, partitionKey);
                ready += stats.readyCount();
                dispatched += stats.dispatchedCount();
            }
        }
        return new TaskQueueDescription(
                namespaceId,
                metadata.name(),
                metadata.partitionCount(),
                metadata.rateLimitOpsPerSec(),
                metadata.versioningJson(),
                ready,
                dispatched);
    }
}
