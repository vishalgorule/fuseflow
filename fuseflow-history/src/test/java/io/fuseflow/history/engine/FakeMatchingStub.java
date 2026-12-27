package io.fuseflow.history.engine;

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
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * In-memory matching stub that keeps workflow and activity queues in memory.
 */
final class FakeMatchingStub implements MatchingStub {

    private final Map<MatchingTaskKind, LinkedHashMap<UUID, MatchingTask>> queues =
            new LinkedHashMap<>();
    private boolean failEnqueue;

    FakeMatchingStub() {
        queues.put(MatchingTaskKind.WORKFLOW, new LinkedHashMap<>());
        queues.put(MatchingTaskKind.ACTIVITY, new LinkedHashMap<>());
        queues.put(MatchingTaskKind.QUERY, new LinkedHashMap<>());
    }

    void failEnqueue(boolean value) {
        this.failEnqueue = value;
    }

    @Override
    public void enqueueWorkflowTask(WorkflowTaskRequest request) {
        if (failEnqueue) {
            throw new RuntimeException("Matching is unavailable");
        }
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
        boolean sticky = request.stickyQueueName() != null && !request.stickyQueueName().isBlank();
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey(
                                sticky
                                        ? "sticky:" + request.stickyQueueName()
                                        : "normal:" + Math.floorMod(request.workflowId().hashCode(), 4))
                        .taskId(UUID.randomUUID())
                        .kind(MatchingTaskKind.WORKFLOW)
                        .routingKey(request.workflowId())
                        .payloadJson(Json.write(payload))
                        .createdAt(Instant.now())
                        .build();
        queues.get(MatchingTaskKind.WORKFLOW).put(task.taskId(), task);
    }

    @Override
    public void enqueueActivityTask(ActivityTaskRequest request) {
        if (failEnqueue) {
            throw new RuntimeException("Matching is unavailable");
        }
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
        payload.put(
                MatchingFields.SCHEDULE_TO_START_TIMEOUT_MS,
                request.scheduleToStartTimeoutMs());
        payload.put(MatchingFields.IDEMPOTENCY_KEY, request.idempotencyKey());
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey(
                                "normal:"
                                        + Math.floorMod(
                                                (request.runId() + "/" + request.activityId())
                                                        .hashCode(),
                                                4))
                        .taskId(UUID.randomUUID())
                        .kind(MatchingTaskKind.ACTIVITY)
                        .routingKey(request.workflowId() + "/" + request.activityId())
                        .payloadJson(Json.write(payload))
                        .createdAt(Instant.now())
                        .build();
        queues.get(MatchingTaskKind.ACTIVITY).put(task.taskId(), task);
    }

    @Override
    public void enqueueQueryTask(QueryTaskRequest request) {
        if (failEnqueue) {
            throw new RuntimeException("Matching is unavailable");
        }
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
                        .partitionKey(
                                "normal:"
                                        + Math.floorMod(request.workflowId().hashCode(), 4))
                        .taskId(UUID.randomUUID())
                        .kind(MatchingTaskKind.QUERY)
                        .routingKey(request.workflowId())
                        .payloadJson(Json.write(payload))
                        .createdAt(Instant.now())
                        .build();
        queues.get(MatchingTaskKind.QUERY).put(task.taskId(), task);
    }

    @Override
    public Optional<MatchingTask> pollWorkflowTask(PollWorkflowTaskRequest request) {
        StickyAttributes sticky = request.stickyAttributes();
        String stickyKey = sticky == null ? null : "sticky:" + sticky.taskQueue();
        String partitionKey =
                request.partition() == null ? null : "normal:" + request.partition();
        if (request.queryOnly()) {
            return poll(MatchingTaskKind.QUERY, null, partitionKey, request.identity());
        }
        Optional<MatchingTask> workflow =
                poll(MatchingTaskKind.WORKFLOW, stickyKey, partitionKey, request.identity());
        if (workflow.isPresent() || stickyKey != null) {
            return workflow;
        }
        return poll(MatchingTaskKind.QUERY, null, partitionKey, request.identity());
    }

    @Override
    public Optional<MatchingTask> pollActivityTask(PollActivityTaskRequest request) {
        String partitionKey =
                request.partition() == null ? null : "normal:" + request.partition();
        return poll(MatchingTaskKind.ACTIVITY, null, partitionKey, request.identity());
    }

    private Optional<MatchingTask> poll(
            MatchingTaskKind kind, String stickyKey, String normalPartition, String identity) {
        LinkedHashMap<UUID, MatchingTask> queue = queues.get(kind);
        for (Map.Entry<UUID, MatchingTask> entry : new java.util.ArrayList<>(queue.entrySet())) {
            MatchingTask task = entry.getValue();
            boolean taskSticky = task.partitionKey().startsWith("sticky:");
            if (stickyKey == null) {
                if (taskSticky) {
                    continue;
                }
                if (normalPartition != null && !normalPartition.equals(task.partitionKey())) {
                    continue;
                }
            } else if (!stickyKey.equals(task.partitionKey())) {
                continue;
            }
            queue.remove(entry.getKey());
            return Optional.of(task);
        }
        return Optional.empty();
    }

    @Override
    public void ack(MatchingTask task) {
        queues.get(task.kind()).remove(task.taskId());
    }

    @Override
    public TaskQueueDescription describe(UUID namespaceId, String queueName) {
        return new TaskQueueDescription(namespaceId, queueName, 1, null, null, 0, 0);
    }
}
