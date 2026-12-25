package io.fuseflow.history.engine;

import io.fuseflow.history.json.Json;
import io.fuseflow.history.matching.ActivityTaskRequest;
import io.fuseflow.history.matching.MatchingFields;
import io.fuseflow.history.matching.MatchingStub;
import io.fuseflow.history.matching.WorkflowTaskRequest;
import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;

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
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey("test")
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
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(request.namespaceId())
                        .queueName(request.queueName())
                        .partitionKey("test")
                        .taskId(UUID.randomUUID())
                        .kind(MatchingTaskKind.ACTIVITY)
                        .routingKey(request.workflowId() + "/" + request.activityId())
                        .payloadJson(Json.write(payload))
                        .createdAt(Instant.now())
                        .build();
        queues.get(MatchingTaskKind.ACTIVITY).put(task.taskId(), task);
    }

    @Override
    public Optional<MatchingTask> pollWorkflowTask(
            UUID namespaceId, String queueName, Duration timeout) {
        return poll(MatchingTaskKind.WORKFLOW);
    }

    @Override
    public Optional<MatchingTask> pollActivityTask(
            UUID namespaceId, String queueName, Duration timeout) {
        return poll(MatchingTaskKind.ACTIVITY);
    }

    private Optional<MatchingTask> poll(MatchingTaskKind kind) {
        LinkedHashMap<UUID, MatchingTask> queue = queues.get(kind);
        if (queue.isEmpty()) {
            return Optional.empty();
        }
        UUID taskId = queue.keySet().iterator().next();
        return Optional.ofNullable(queue.remove(taskId));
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
