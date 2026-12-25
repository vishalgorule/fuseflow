package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CreateExecutionResult.CreateOutcome;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Start transition: validates the request, creates the execution with the first two history
 * events, and records the request ID for deduplication in the same store transaction.
 */
final class WorkflowStarter {

    private static final Duration REQUEST_ID_TTL = Duration.ofDays(3650);

    private final MetadataStore metadataStore;
    private final HistorySupport support;

    WorkflowStarter(MetadataStore metadataStore, HistorySupport support) {
        this.metadataStore = metadataStore;
        this.support = support;
    }

    StartWorkflowResult start(StartWorkflowRequest request) {
        validate(request);
        Namespace namespace = requireNamespace(request.namespaceId());
        int shardId = support.shardIdFor(namespace.namespaceId(), request.workflowId());
        String requestId = HistorySupport.blankToNull(request.requestId());

        long rangeId = support.ensureOwned(shardId);
        Instant now = support.now();
        UUID runId = UUID.randomUUID();

        List<HistoryEvent> events = startEvents(request, runId, now);
        List<ShardTask> tasks = startTasks(request, runId, shardId, now, events);
        CreateExecutionRequest createRequest =
                createRequest(
                        namespace,
                        request,
                        requestId,
                        requestId == null ? null : now.plus(REQUEST_ID_TTL),
                        runId,
                        shardId,
                        rangeId,
                        now,
                        events,
                        tasks);

        CreateExecutionResult result;
        try {
            result = support.executionStore().createExecution(createRequest);
        } catch (StoreException.Fenced e) {
            support.shards().release(shardId);
            throw new HistoryException(Code.OWNER_MISMATCH, e.getMessage());
        } catch (StoreException.AlreadyExists e) {
            throw new HistoryException(Code.ALREADY_EXISTS, e.getMessage());
        } catch (StoreException.InvalidArgument e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, e.getMessage());
        }
        return new StartWorkflowResult(
                namespace.namespaceId(),
                request.workflowId(),
                result.runId(),
                result.outcome() == CreateOutcome.CREATED);
    }

    private static void validate(StartWorkflowRequest request) {
        if (request == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Start request is required");
        }
        HistorySupport.requireText(request.workflowId(), "workflowId");
        HistorySupport.requireText(request.workflowType(), "workflowType");
        HistorySupport.requireText(request.taskQueue(), "taskQueue");
        if (request.workflowTaskTimeoutMs() < 0
                || request.workflowRunTimeoutMs() < 0
                || request.workflowExecutionTimeoutMs() < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Timeouts must not be negative");
        }
    }

    private Namespace requireNamespace(UUID namespaceId) {
        Namespace namespace = metadataStore.getNamespace(namespaceId);
        if (namespace == null) {
            throw new HistoryException(Code.NOT_FOUND, "Namespace not found: " + namespaceId);
        }
        if (namespace.status() != Namespace.NamespaceStatus.REGISTERED) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Namespace is not accepting starts: " + namespace.name());
        }
        return namespace;
    }

    private static List<HistoryEvent> startEvents(
            StartWorkflowRequest request, UUID runId, Instant now) {
        Map<String, Object> startData = new LinkedHashMap<>();
        startData.put(HistoryFields.WORKFLOW_ID, request.workflowId());
        startData.put(HistoryFields.RUN_ID, runId.toString());
        startData.put(HistoryFields.WORKFLOW_TYPE, request.workflowType());
        startData.put(HistoryFields.TASK_QUEUE, request.taskQueue());
        startData.put(HistoryFields.INPUT, request.input());
        startData.put(
                HistoryFields.WORKFLOW_EXECUTION_TIMEOUT_MS,
                request.workflowExecutionTimeoutMs());
        startData.put(HistoryFields.WORKFLOW_RUN_TIMEOUT_MS, request.workflowRunTimeoutMs());
        startData.put(HistoryFields.WORKFLOW_TASK_TIMEOUT_MS, request.workflowTaskTimeoutMs());
        startData.put(HistoryFields.MEMO, request.memo());
        startData.put(HistoryFields.SEARCH_ATTRIBUTES, request.searchAttributes());
        startData.put(HistoryFields.IDENTITY, request.identity());
        startData.put(HistoryFields.BUILD_ID, request.buildId());

        Map<String, Object> scheduledData = new LinkedHashMap<>();
        scheduledData.put(HistoryFields.TASK_QUEUE, request.taskQueue());
        scheduledData.put(HistoryFields.ATTEMPT, 1);
        scheduledData.put(HistoryFields.SCHEDULED_TIME, now.toString());

        List<HistoryEvent> events = new ArrayList<>();
        events.add(
                new HistoryEvent(1, now, EventTypes.WORKFLOW_EXECUTION_STARTED, Json.write(startData)));
        events.add(
                new HistoryEvent(
                        2, now, EventTypes.WORKFLOW_TASK_SCHEDULED, Json.write(scheduledData)));
        return events;
    }

    private static List<ShardTask> startTasks(
            StartWorkflowRequest request,
            UUID runId,
            int shardId,
            Instant now,
            List<HistoryEvent> events) {
        Map<String, Object> transferPayload = new LinkedHashMap<>();
        transferPayload.put(HistoryFields.NAMESPACE_ID, request.namespaceId().toString());
        transferPayload.put(HistoryFields.WORKFLOW_ID, request.workflowId());
        transferPayload.put(HistoryFields.RUN_ID, runId.toString());
        transferPayload.put(HistoryFields.TASK_QUEUE, request.taskQueue());
        transferPayload.put(HistoryFields.SCHEDULED_EVENT_ID, 2L);
        transferPayload.put(HistoryFields.ATTEMPT, 1);

        List<ShardTask> tasks = new ArrayList<>();
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type(EventTypes.SHARD_TASK_ADD_WORKFLOW_TASK)
                        .namespaceId(request.namespaceId())
                        .workflowId(request.workflowId())
                        .runId(runId)
                        .visibilityTime(now)
                        .payloadJson(Json.write(transferPayload))
                        .createdAt(now)
                        .dedupeKey("transfer:wf:" + runId + ":2:1")
                        .build());
        tasks.add(
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.VISIBILITY)
                        .type(EventTypes.SHARD_TASK_VISIBILITY_UPSERT)
                        .namespaceId(request.namespaceId())
                        .workflowId(request.workflowId())
                        .runId(runId)
                        .visibilityTime(now)
                        .payloadJson("{}")
                        .createdAt(now)
                        .dedupeKey("vis:" + runId + ":start")
                        .build());
        tasks.add(
                HistorySupport.replicationTask(
                        shardId,
                        request.namespaceId(),
                        request.workflowId(),
                        runId,
                        events,
                        now));
        return tasks;
    }

    private static CreateExecutionRequest createRequest(
            Namespace namespace,
            StartWorkflowRequest request,
            String requestId,
            Instant requestIdExpiresAt,
            UUID runId,
            int shardId,
            long rangeId,
            Instant now,
            List<HistoryEvent> events,
            List<ShardTask> tasks) {
        String memoJson = request.memo().isEmpty() ? null : Json.write(request.memo());
        String searchAttributesJson =
                request.searchAttributes().isEmpty() ? null : Json.write(request.searchAttributes());
        return CreateExecutionRequest.builder()
                .shardId(shardId)
                .rangeId(rangeId)
                .namespaceId(namespace.namespaceId())
                .workflowId(request.workflowId())
                .runId(runId)
                .workflowType(request.workflowType())
                .taskQueue(request.taskQueue())
                .startTime(now)
                .requestId(requestId)
                .requestIdExpiresAt(requestIdExpiresAt)
                .retentionDays(namespace.retentionDays())
                .memoJson(memoJson)
                .searchAttributesJson(searchAttributesJson)
                .buildId(HistorySupport.blankToNull(request.buildId()))
                .conflictPolicy(request.conflictPolicy())
                .reusePolicy(request.reusePolicy())
                .events(events)
                .tasks(tasks)
                .build();
    }
}
