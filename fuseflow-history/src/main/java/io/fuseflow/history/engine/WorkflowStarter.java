package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.history.visibility.SearchAttributes;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.contracts.model.ConflictPolicy;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CreateExecutionResult.CreateOutcome;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExistingRunTermination;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.contracts.model.WorkerVersioningRules;
import io.fuseflow.contracts.model.WorkflowStatus;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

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

    private static final int MAX_CONFLICT_ATTEMPTS = 3;

    private final MetadataStore metadataStore;
    private final HistorySupport support;

    WorkflowStarter(MetadataStore metadataStore, HistorySupport support) {
        this.metadataStore = metadataStore;
        this.support = support;
    }

    StartWorkflowResult start(StartWorkflowRequest request) {
        validate(request);
        SearchAttributes.validateAndConvert(
                request.searchAttributes(), metadataStore.listSearchAttributes());
        Namespace namespace = requireNamespace(request.namespaceId());
        int shardId = support.shardIdFor(namespace.namespaceId(), request.workflowId());
        String requestId = HistorySupport.blankToNull(request.requestId());
        long rangeId = support.ensureOwned(shardId);
        UUID runId = UUID.randomUUID();
        TaskQueueMetadata queue = metadataStore.getTaskQueue(namespace.namespaceId(), request.taskQueue());
        WorkerVersioningRules versioning =
                queue == null || queue.versioningJson() == null
                        ? WorkerVersioningRules.none()
                        : parseRules(queue.versioningJson());
        String routingBuildId =
                versioning.enabled()
                        ? versioning.resolveBuildId(request.workflowId(), request.buildId())
                        : null;
        String executionBuildId =
                versioning.enabled()
                        ? HistorySupport.blankToNull(routingBuildId)
                        : HistorySupport.blankToNull(request.buildId());

        for (int attempt = 0; attempt < MAX_CONFLICT_ATTEMPTS; attempt++) {
            Instant now = support.now();
            ExistingRunTermination termination = prepareTerminateExisting(request, shardId, now);
            List<HistoryEvent> events =
                    startEvents(request, runId, now, null, routingBuildId);
            List<ShardTask> tasks =
                    startTasks(request, runId, shardId, now, events, routingBuildId);
            CreateExecutionRequest createRequest =
                    createRequest(
                            namespace,
                            request,
                            requestId,
                            runId,
                            shardId,
                            rangeId,
                            now,
                            termination,
                            events,
                            tasks,
                            executionBuildId);
            try {
                CreateExecutionResult result =
                        support.executionStore().createExecution(createRequest);
                support.notifyHistoryChanged(namespace.namespaceId(), request.workflowId());
                return new StartWorkflowResult(
                        namespace.namespaceId(),
                        request.workflowId(),
                        result.runId(),
                        result.outcome() == CreateOutcome.CREATED);
            } catch (StoreException.Fenced e) {
                support.shards().release(shardId);
                throw new HistoryException(Code.OWNER_MISMATCH, e.getMessage());
            } catch (StoreException.Conflict e) {
                if (attempt + 1 < MAX_CONFLICT_ATTEMPTS) {
                    continue;
                }
                throw new HistoryException(
                        Code.UNAVAILABLE, "Concurrent start conflict: " + e.getMessage());
            } catch (StoreException.AlreadyExists e) {
                throw new HistoryException(Code.ALREADY_EXISTS, e.getMessage());
            } catch (StoreException.InvalidArgument e) {
                throw new HistoryException(Code.INVALID_ARGUMENT, e.getMessage());
            }
        }
        throw new HistoryException(
                Code.UNAVAILABLE, "Could not start workflow: " + request.workflowId());
    }

    private static WorkerVersioningRules parseRules(String json) {
        try {
            return WorkerVersioningRules.parse(json);
        } catch (RuntimeException e) {
            return WorkerVersioningRules.none();
        }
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

    private ExistingRunTermination prepareTerminateExisting(
            StartWorkflowRequest request, int shardId, Instant now) {
        if (request.conflictPolicy() != ConflictPolicy.TERMINATE_EXISTING) {
            return null;
        }
        CurrentExecution current =
                support.executionStore()
                        .getCurrentExecution(shardId, request.namespaceId(), request.workflowId());
        if (current == null || current.status() != WorkflowStatus.RUNNING) {
            return null;
        }
        ExecutionLoad load =
                support.executionStore()
                        .loadExecution(
                                shardId,
                                request.namespaceId(),
                                request.workflowId(),
                                current.runId());
        if (load == null || load.execution().status() != WorkflowStatus.RUNNING) {
            return null;
        }
        ExecutionRecord existing = load.execution();
        long eventId = existing.nextEventId();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.REASON, "Workflow ID conflict policy TERMINATE_EXISTING");
        data.put(HistoryFields.DETAILS, null);
        data.put(HistoryFields.IDENTITY, request.identity());
        HistoryEvent terminated =
                new HistoryEvent(
                        eventId,
                        now,
                        EventTypes.WORKFLOW_EXECUTION_TERMINATED,
                        Json.write(data));
        WorkflowState clearedState = new WorkflowState();
        ExecutionSnapshot snapshot =
                new ExecutionSnapshot(eventId, clearedState.toSnapshotJson(), now);
        List<ShardTask> tasks =
                List.of(
                        HistorySupport.visibilityCloseTask(existing, now, eventId),
                        HistorySupport.retentionTask(
                                existing, now, support.retentionMillis(existing)),
                        HistorySupport.replicationTask(existing, List.of(terminated), now));
        return new ExistingRunTermination(
                existing.runId(),
                existing.nextEventId(),
                existing.dbRecordVersion(),
                terminated,
                snapshot,
                tasks);
    }

    static List<HistoryEvent> startEvents(
            StartWorkflowRequest request, UUID runId, Instant now, String continuedFromRunId) {
        return startEvents(
                request, runId, now, continuedFromRunId, HistorySupport.blankToNull(request.buildId()));
    }

    static List<HistoryEvent> startEvents(
            StartWorkflowRequest request,
            UUID runId,
            Instant now,
            String continuedFromRunId,
            String assignedBuildId) {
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
        if (request.parentWorkflowId() != null) {
            startData.put(HistoryFields.PARENT_WORKFLOW_ID, request.parentWorkflowId());
            if (request.parentRunId() != null) {
                startData.put(HistoryFields.PARENT_RUN_ID, request.parentRunId().toString());
            }
            startData.put(
                    HistoryFields.PARENT_INITIATED_EVENT_ID, request.parentInitiatedEventId());
            startData.put(
                    HistoryFields.PARENT_CLOSE_POLICY,
                    request.parentClosePolicy() == null
                            ? EventTypes.PARENT_CLOSE_TERMINATE
                            : request.parentClosePolicy());
        }
        if (continuedFromRunId != null) {
            startData.put(HistoryFields.CONTINUED_FROM_RUN_ID, continuedFromRunId);
        }

        Map<String, Object> scheduledData = new LinkedHashMap<>();
        scheduledData.put(HistoryFields.TASK_QUEUE, request.taskQueue());
        scheduledData.put(HistoryFields.ATTEMPT, 1);
        scheduledData.put(HistoryFields.SCHEDULED_TIME, now.toString());
        if (HistorySupport.blankToNull(assignedBuildId) != null) {
            scheduledData.put(HistoryFields.BUILD_ID, assignedBuildId);
        }

        List<HistoryEvent> events = new ArrayList<>();
        events.add(
                new HistoryEvent(1, now, EventTypes.WORKFLOW_EXECUTION_STARTED, Json.write(startData)));
        events.add(
                new HistoryEvent(
                        2, now, EventTypes.WORKFLOW_TASK_SCHEDULED, Json.write(scheduledData)));
        return events;
    }

    static List<ShardTask> startTasks(
            StartWorkflowRequest request,
            UUID runId,
            int shardId,
            Instant now,
            List<HistoryEvent> events) {
        return startTasks(
                request, runId, shardId, now, events, HistorySupport.blankToNull(request.buildId()));
    }

    static List<ShardTask> startTasks(
            StartWorkflowRequest request,
            UUID runId,
            int shardId,
            Instant now,
            List<HistoryEvent> events,
            String assignedBuildId) {
        Map<String, Object> transferPayload = new LinkedHashMap<>();
        transferPayload.put(HistoryFields.NAMESPACE_ID, request.namespaceId().toString());
        transferPayload.put(HistoryFields.WORKFLOW_ID, request.workflowId());
        transferPayload.put(HistoryFields.RUN_ID, runId.toString());
        transferPayload.put(HistoryFields.TASK_QUEUE, request.taskQueue());
        transferPayload.put(HistoryFields.SCHEDULED_EVENT_ID, 2L);
        transferPayload.put(HistoryFields.ATTEMPT, 1);
        if (HistorySupport.blankToNull(assignedBuildId) != null) {
            transferPayload.put(HistoryFields.BUILD_ID, assignedBuildId);
        }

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
        long runTimeoutMs =
                request.workflowRunTimeoutMs() > 0
                        ? request.workflowRunTimeoutMs()
                        : Math.max(0, request.workflowExecutionTimeoutMs());
        if (runTimeoutMs > 0) {
            Map<String, Object> timerPayload = new LinkedHashMap<>();
            timerPayload.put(HistoryFields.RUN_ID, runId.toString());
            tasks.add(
                    ShardTask.builder()
                            .shardId(shardId)
                            .kind(ShardTaskKind.TIMER)
                            .type(EventTypes.SHARD_TASK_RUN_TIMEOUT)
                            .namespaceId(request.namespaceId())
                            .workflowId(request.workflowId())
                            .runId(runId)
                            .visibilityTime(now.plusMillis(runTimeoutMs))
                            .payloadJson(Json.write(timerPayload))
                            .createdAt(now)
                            .dedupeKey("timer:run:" + runId)
                            .build());
        }
        return tasks;
    }

    private static CreateExecutionRequest createRequest(
            Namespace namespace,
            StartWorkflowRequest request,
            String requestId,
            UUID runId,
            int shardId,
            long rangeId,
            Instant now,
            ExistingRunTermination terminateExisting,
            List<HistoryEvent> events,
            List<ShardTask> tasks,
            String executionBuildId) {
        String memoJson =
                request.memo() == null || request.memo().isEmpty() ? null : Json.write(request.memo());
        String searchAttributesJson =
                request.searchAttributes() == null || request.searchAttributes().isEmpty()
                        ? null
                        : Json.write(request.searchAttributes());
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
                .retentionDays(namespace.retentionDays())
                .memoJson(memoJson)
                .searchAttributesJson(searchAttributesJson)
                .buildId(executionBuildId)
                .parentWorkflowId(HistorySupport.blankToNull(request.parentWorkflowId()))
                .rootWorkflowId(HistorySupport.blankToNull(request.rootWorkflowId()))
                .conflictPolicy(request.conflictPolicy())
                .reusePolicy(request.reusePolicy())
                .terminateExisting(terminateExisting)
                .events(events)
                .tasks(tasks)
                .build();
    }
}
