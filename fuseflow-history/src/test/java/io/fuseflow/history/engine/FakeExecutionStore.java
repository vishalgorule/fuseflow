package io.fuseflow.history.engine;

import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.contracts.model.ConflictPolicy;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CreateExecutionResult.CreateOutcome;
import io.fuseflow.persistence.spi.model.ContinuedRun;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ExecutionUpdateResult;
import io.fuseflow.persistence.spi.model.ExistingRunTermination;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskState;
import io.fuseflow.contracts.model.WorkflowStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * In-memory execution store that mirrors the contract needed by the history engine tests.
 */
final class FakeExecutionStore implements ExecutionStore {

    private final Map<Integer, ShardState> shardStates = new LinkedHashMap<>();
    private final Map<ExecutionKey, ExecutionRecord> executions = new LinkedHashMap<>();
    private final Map<ExecutionKey, List<HistoryEvent>> eventLog = new LinkedHashMap<>();
    private final Map<ExecutionKey, ExecutionSnapshot> snapshots = new LinkedHashMap<>();
    private final Map<Integer, LinkedHashMap<Long, ShardTask>> shardTasks = new LinkedHashMap<>();
    private final Map<WorkflowKey, CurrentExecution> currentExecutions = new LinkedHashMap<>();
    private final Map<RequestKey, RequestIdRecord> requestIds = new LinkedHashMap<>();
    private long nextTaskId = 1;

    @Override
    public ShardState getShardState(int shardId) {
        return shardStates.get(shardId);
    }

    @Override
    public ShardState claimShard(int shardId, String ownerId, Duration ttl) {
        ShardState existing = shardStates.get(shardId);
        long rangeId = existing == null ? 1 : existing.rangeId() + 1;
        ShardState state =
                new ShardState(
                        shardId,
                        rangeId,
                        ownerId,
                        Instant.now().plus(ttl),
                        Instant.now());
        shardStates.put(shardId, state);
        return state;
    }

    @Override
    public int renewShards(String ownerId, List<ShardLease> leases, Duration ttl) {
        int renewed = 0;
        for (ShardLease lease : leases) {
            ShardState state = shardStates.get(lease.shardId());
            if (state != null
                    && ownerId.equals(state.ownerId())
                    && state.rangeId() == lease.rangeId()) {
                shardStates.put(
                        lease.shardId(),
                        new ShardState(
                                state.shardId(),
                                state.rangeId(),
                                ownerId,
                                Instant.now().plus(ttl),
                                Instant.now()));
                renewed++;
            }
        }
        return renewed;
    }

    @Override
    public boolean releaseShard(int shardId, String ownerId, long rangeId) {
        ShardState state = shardStates.get(shardId);
        if (state == null || !ownerId.equals(state.ownerId()) || state.rangeId() != rangeId) {
            return false;
        }
        shardStates.put(
                shardId,
                new ShardState(shardId, rangeId, null, null, Instant.now()));
        return true;
    }

    @Override
    public List<ShardState> listShardStates() {
        return new ArrayList<>(shardStates.values());
    }

    @Override
    public CurrentExecution getCurrentExecution(int shardId, UUID namespaceId, String workflowId) {
        return currentExecutions.get(new WorkflowKey(shardId, namespaceId, workflowId));
    }

    @Override
    public ExecutionLoad loadExecution(
            int shardId, UUID namespaceId, String workflowId, UUID runId) {
        ExecutionKey key = new ExecutionKey(shardId, namespaceId, workflowId, runId);
        ExecutionRecord execution = executions.get(key);
        if (execution == null) {
            return null;
        }
        ExecutionSnapshot snapshot = snapshots.get(key);
        long from = snapshot == null ? 1 : snapshot.snapshotEventId() + 1;
        List<HistoryEvent> events =
                eventLog.getOrDefault(key, List.of()).stream()
                        .filter(event -> event.eventId() >= from)
                        .toList();
        return new ExecutionLoad(execution, snapshot, events);
    }

    @Override
    public CreateExecutionResult createExecution(CreateExecutionRequest request) {
        WorkflowKey workflowKey =
                new WorkflowKey(request.shardId(), request.namespaceId(), request.workflowId());
        if (request.requestId() != null) {
            RequestKey requestKey =
                    new RequestKey(
                            request.namespaceId(), request.workflowId(), request.requestId());
            RequestIdRecord existing = requestIds.get(requestKey);
            if (existing != null) {
                ExecutionRecord existingExecution =
                        executions.get(
                                new ExecutionKey(
                                        request.shardId(),
                                        request.namespaceId(),
                                        request.workflowId(),
                                        existing.runId()));
                if (existingExecution != null) {
                    return new CreateExecutionResult(
                            CreateOutcome.EXISTING,
                            existingExecution.runId(),
                            existingExecution.nextEventId(),
                            existingExecution.dbRecordVersion());
                }
                requestIds.remove(requestKey);
            }
        }
        CurrentExecution current = currentExecutions.get(workflowKey);
        if (current != null) {
            ExecutionRecord existing =
                    executions.get(
                            new ExecutionKey(
                                    request.shardId(),
                                    request.namespaceId(),
                                    request.workflowId(),
                                    current.runId()));
            if (existing != null && existing.status() == WorkflowStatus.RUNNING) {
                if (request.conflictPolicy() == ConflictPolicy.FAIL) {
                    throw new StoreException.AlreadyExists(
                            "Workflow already open: " + request.workflowId());
                }
                if (request.conflictPolicy() == ConflictPolicy.USE_EXISTING) {
                    return new CreateExecutionResult(
                            CreateOutcome.EXISTING,
                            existing.runId(),
                            existing.nextEventId(),
                            existing.dbRecordVersion());
                }
                ExistingRunTermination termination = request.terminateExisting();
                if (termination == null
                        || !termination.runId().equals(existing.runId())
                        || termination.expectedNextEventId() != existing.nextEventId()
                        || termination.expectedRecordVersion() != existing.dbRecordVersion()
                        || termination.event().eventId() != existing.nextEventId()) {
                    throw new StoreException.Conflict("Current run changed");
                }
                closeExisting(existing, WorkflowStatus.TERMINATED, request.startTime(), termination);
            } else if (existing != null) {
                switch (request.reusePolicy()) {
                    case ALLOW_DUPLICATE -> {
                    }
                    case ALLOW_DUPLICATE_FAILED_ONLY -> {
                        if (existing.status() != WorkflowStatus.FAILED
                                && existing.status() != WorkflowStatus.TIMED_OUT
                                && existing.status() != WorkflowStatus.CANCELED
                                && existing.status() != WorkflowStatus.TERMINATED) {
                            throw new StoreException.AlreadyExists(
                                    "Duplicate workflow rejected: " + request.workflowId());
                        }
                    }
                    case REJECT_DUPLICATE -> throw new StoreException.AlreadyExists(
                            "Duplicate workflow rejected: " + request.workflowId());
                }
            }
        }
        long nextEventId = validateContiguous(1, request.events());
        ExecutionRecord execution =
                ExecutionRecord.builder()
                        .shardId(request.shardId())
                        .namespaceId(request.namespaceId())
                        .workflowId(request.workflowId())
                        .runId(request.runId())
                        .workflowType(request.workflowType())
                        .taskQueue(request.taskQueue())
                        .status(WorkflowStatus.RUNNING)
                        .startTime(request.startTime())
                        .nextEventId(nextEventId)
                        .dbRecordVersion(0)
                        .memoJson(request.memoJson())
                        .searchAttributesJson(request.searchAttributesJson())
                        .buildId(request.buildId())
                        .parentWorkflowId(request.parentWorkflowId())
                        .rootWorkflowId(request.rootWorkflowId())
                        .requestId(request.requestId())
                        .retentionDays(request.retentionDays())
                        .build();
        ExecutionKey executionKey =
                new ExecutionKey(
                        request.shardId(),
                        request.namespaceId(),
                        request.workflowId(),
                        request.runId());
        executions.put(executionKey, execution);
        eventLog.put(executionKey, new ArrayList<>(request.events()));
        currentExecutions.put(
                workflowKey,
                new CurrentExecution(
                        request.shardId(),
                        request.namespaceId(),
                        request.workflowId(),
                        request.runId(),
                        WorkflowStatus.RUNNING,
                        0,
                        request.startTime()));
        insertTasks(request.shardId(), request.tasks());
        if (request.requestId() != null) {
            requestIds.put(
                    new RequestKey(
                            request.namespaceId(), request.workflowId(), request.requestId()),
                    new RequestIdRecord(
                            request.namespaceId(),
                            request.workflowId(),
                            request.requestId(),
                            request.runId(),
                            request.startTime()));
        }
        return new CreateExecutionResult(CreateOutcome.CREATED, request.runId(), nextEventId, 0);
    }

    @Override
    public ExecutionUpdateResult updateExecution(ExecutionUpdateRequest request) {
        ExecutionKey key =
                new ExecutionKey(
                        request.shardId(),
                        request.namespaceId(),
                        request.workflowId(),
                        request.runId());
        ExecutionRecord existing = executions.get(key);
        if (existing == null) {
            throw new StoreException.NotFound("Execution not found: " + request.runId());
        }
        if (existing.nextEventId() != request.expectedNextEventId()
                || existing.dbRecordVersion() != request.expectedRecordVersion()) {
            throw new StoreException.Conflict("Execution version mismatch");
        }
        long nextEventId = validateContiguous(existing.nextEventId(), request.events());
        WorkflowStatus status =
                request.closeStatus() == null ? existing.status() : request.closeStatus();
        Instant closeTime =
                request.closeTime() == null ? existing.closeTime() : request.closeTime();
        ExecutionRecord updated =
                ExecutionRecord.builder()
                        .shardId(existing.shardId())
                        .namespaceId(existing.namespaceId())
                        .workflowId(existing.workflowId())
                        .runId(existing.runId())
                        .workflowType(existing.workflowType())
                        .taskQueue(existing.taskQueue())
                        .status(status)
                        .startTime(existing.startTime())
                        .closeTime(closeTime)
                        .executionTime(existing.executionTime())
                        .nextEventId(nextEventId)
                        .dbRecordVersion(existing.dbRecordVersion() + 1)
                        .memoJson(existing.memoJson())
                        .searchAttributesJson(
                                request.searchAttributesJson() == null
                                        ? existing.searchAttributesJson()
                                        : request.searchAttributesJson())
                        .buildId(
                                request.buildId() == null
                                        ? existing.buildId()
                                        : request.buildId())
                        .parentWorkflowId(existing.parentWorkflowId())
                        .rootWorkflowId(existing.rootWorkflowId())
                        .requestId(existing.requestId())
                        .retentionDays(
                                request.retentionDays() == null
                                        ? existing.retentionDays()
                                        : request.retentionDays())
                        .build();
        executions.put(key, updated);
        eventLog.get(key).addAll(request.events());
        if (request.snapshot() != null) {
            snapshots.put(key, request.snapshot());
        }
        insertTasks(request.shardId(), request.tasks());
        currentExecutions.computeIfPresent(
                new WorkflowKey(
                        request.shardId(), request.namespaceId(), request.workflowId()),
                (wfKey, previous) ->
                        new CurrentExecution(
                                previous.shardId(),
                                previous.namespaceId(),
                                previous.workflowId(),
                                previous.runId(),
                                status,
                                previous.dbRecordVersion() + 1,
                                Instant.now()));
        if (request.continuedRun() != null) {
            insertContinuedRun(request.continuedRun());
        }
        return new ExecutionUpdateResult(nextEventId, existing.dbRecordVersion() + 1);
    }

    @Override
    public List<HistoryEvent> getHistory(
            int shardId,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            long toEventId,
            int maxBytes) {
        return eventLog
                .getOrDefault(new ExecutionKey(shardId, namespaceId, workflowId, runId), List.of())
                .stream()
                .filter(event -> event.eventId() >= fromEventId && event.eventId() <= toEventId)
                .toList();
    }

    @Override
    public List<ShardTask> appendShardTasks(int shardId, List<ShardTask> tasks) {
        return insertTasks(shardId, tasks);
    }

    @Override
    public List<ShardTask> pollShardTasks(
            int shardId, Set<ShardTaskKind> kinds, Instant now, int limit) {
        LinkedHashMap<Long, ShardTask> tasks =
                shardTasks.computeIfAbsent(shardId, ignored -> new LinkedHashMap<>());
        List<ShardTask> ready =
                tasks.values().stream()
                        .filter(
                                task ->
                                        task.state() == ShardTaskState.READY
                                                && kinds.contains(task.kind())
                                                && !task.visibilityTime().isAfter(now))
                        .sorted(Comparator.comparingLong(ShardTask::taskId))
                        .limit(limit)
                        .toList();
        List<ShardTask> result = new ArrayList<>();
        for (ShardTask task : ready) {
            ShardTask leased =
                    withState(
                            task,
                            task.state(),
                            task.attempt() + 1,
                            now.plusSeconds(30));
            tasks.put(task.taskId(), leased);
            result.add(leased);
        }
        return result;
    }

    @Override
    public void completeShardTask(int shardId, long taskId, Instant retryAt) {
        ShardTask task = getTask(shardId, taskId);
        if (task == null) {
            return;
        }
        ShardTask updated =
                retryAt == null
                        ? withState(task, ShardTaskState.DONE, task.attempt(), task.visibilityTime())
                        : withState(task, ShardTaskState.READY, task.attempt(), retryAt);
        shardTasks.get(shardId).put(taskId, updated);
    }

    @Override
    public void failShardTask(int shardId, long taskId) {
        ShardTask task = getTask(shardId, taskId);
        if (task == null) {
            return;
        }
        shardTasks
                .get(shardId)
                .put(taskId, withState(task, ShardTaskState.FAILED, task.attempt(), task.visibilityTime()));
    }

    @Override
    public int deleteExecutionData(
            int shardId, UUID namespaceId, String workflowId, UUID runId, Long upToEventId) {
        ExecutionKey key = new ExecutionKey(shardId, namespaceId, workflowId, runId);
        if (upToEventId != null) {
            List<HistoryEvent> events = eventLog.get(key);
            if (events == null) {
                return 0;
            }
            List<HistoryEvent> kept = new ArrayList<>();
            int deleted = 0;
            for (HistoryEvent event : events) {
                if (event.eventId() <= upToEventId) {
                    deleted++;
                } else {
                    kept.add(event);
                }
            }
            eventLog.put(key, kept);
            return deleted;
        }
        int deleted = eventLog.getOrDefault(key, List.of()).size();
        eventLog.remove(key);
        snapshots.remove(key);
        executions.remove(key);
        WorkflowKey workflowKey = new WorkflowKey(shardId, namespaceId, workflowId);
        CurrentExecution current = currentExecutions.get(workflowKey);
        if (current != null && current.runId().equals(runId)) {
            currentExecutions.remove(workflowKey);
        }
        LinkedHashMap<Long, ShardTask> tasks = shardTasks.get(shardId);
        if (tasks != null) {
            tasks.values()
                    .removeIf(
                            task ->
                                    runId.equals(task.runId())
                                            && (task.state() == ShardTaskState.DONE
                                                    || task.state() == ShardTaskState.FAILED));
        }
        requestIds.entrySet()
                .removeIf(
                        entry ->
                                entry.getKey().namespaceId().equals(namespaceId)
                                        && entry.getKey().workflowId().equals(workflowId)
                                        && runId.equals(entry.getValue().runId()));
        return deleted;
    }

    ShardTask getTask(int shardId, long taskId) {
        return shardTasks.getOrDefault(shardId, new LinkedHashMap<>()).get(taskId);
    }

    List<ShardTask> tasks() {
        List<ShardTask> result = new ArrayList<>();
        for (LinkedHashMap<Long, ShardTask> tasks : shardTasks.values()) {
            result.addAll(tasks.values());
        }
        return result;
    }

    private void insertContinuedRun(ContinuedRun run) {
        long nextEventId = validateContiguous(1, run.events());
        ExecutionRecord execution =
                ExecutionRecord.builder()
                        .shardId(run.shardId())
                        .namespaceId(run.namespaceId())
                        .workflowId(run.workflowId())
                        .runId(run.runId())
                        .workflowType(run.workflowType())
                        .taskQueue(run.taskQueue())
                        .status(WorkflowStatus.RUNNING)
                        .startTime(run.startTime())
                        .nextEventId(nextEventId)
                        .dbRecordVersion(0)
                        .memoJson(run.memoJson())
                        .searchAttributesJson(run.searchAttributesJson())
                        .buildId(run.buildId())
                        .parentWorkflowId(run.parentWorkflowId())
                        .rootWorkflowId(run.rootWorkflowId())
                        .retentionDays(run.retentionDays())
                        .build();
        ExecutionKey key =
                new ExecutionKey(
                        run.shardId(), run.namespaceId(), run.workflowId(), run.runId());
        executions.put(key, execution);
        eventLog.put(key, new ArrayList<>(run.events()));
        currentExecutions.put(
                new WorkflowKey(run.shardId(), run.namespaceId(), run.workflowId()),
                new CurrentExecution(
                        run.shardId(),
                        run.namespaceId(),
                        run.workflowId(),
                        run.runId(),
                        WorkflowStatus.RUNNING,
                        0,
                        run.startTime()));
        insertTasks(run.shardId(), run.tasks());
    }

    private void closeExisting(
            ExecutionRecord existing,
            WorkflowStatus status,
            Instant now,
            ExistingRunTermination termination) {
        ExecutionKey key =
                new ExecutionKey(
                        existing.shardId(),
                        existing.namespaceId(),
                        existing.workflowId(),
                        existing.runId());
        long nextEventId = validateContiguous(existing.nextEventId(), List.of(termination.event()));
        ExecutionRecord closed =
                ExecutionRecord.builder()
                        .shardId(existing.shardId())
                        .namespaceId(existing.namespaceId())
                        .workflowId(existing.workflowId())
                        .runId(existing.runId())
                        .workflowType(existing.workflowType())
                        .taskQueue(existing.taskQueue())
                        .status(status)
                        .startTime(existing.startTime())
                        .closeTime(now)
                        .executionTime(existing.executionTime())
                        .nextEventId(nextEventId)
                        .dbRecordVersion(existing.dbRecordVersion() + 1)
                        .memoJson(existing.memoJson())
                        .searchAttributesJson(existing.searchAttributesJson())
                        .buildId(existing.buildId())
                        .parentWorkflowId(existing.parentWorkflowId())
                        .rootWorkflowId(existing.rootWorkflowId())
                        .requestId(existing.requestId())
                        .retentionDays(existing.retentionDays())
                        .build();
        executions.put(key, closed);
        eventLog.get(key).add(termination.event());
        if (termination.snapshot() != null) {
            snapshots.put(key, termination.snapshot());
        }
        insertTasks(existing.shardId(), termination.tasks());
    }

    private List<ShardTask> insertTasks(int shardId, List<ShardTask> tasks) {
        LinkedHashMap<Long, ShardTask> stored =
                shardTasks.computeIfAbsent(shardId, ignored -> new LinkedHashMap<>());
        List<ShardTask> result = new ArrayList<>();
        for (ShardTask task : tasks) {
            if (task.dedupeKey() != null) {
                ShardTask existing =
                        stored.values().stream()
                                .filter(
                                        candidate ->
                                                task.dedupeKey().equals(candidate.dedupeKey()))
                                .findFirst()
                                .orElse(null);
                if (existing != null) {
                    result.add(existing);
                    continue;
                }
            }
            ShardTask assigned = withTaskId(task, nextTaskId++);
            stored.put(assigned.taskId(), assigned);
            result.add(assigned);
        }
        return result;
    }

    private static long validateContiguous(long expected, List<HistoryEvent> events) {
        long current = expected;
        for (HistoryEvent event : events) {
            if (event.eventId() != current) {
                throw new StoreException.InvalidArgument(
                        "Expected event id " + current + " but got " + event.eventId());
            }
            current++;
        }
        return current;
    }

    private static ShardTask withTaskId(ShardTask task, long taskId) {
        return new ShardTask(
                taskId,
                task.shardId(),
                task.kind(),
                task.type(),
                task.namespaceId(),
                task.workflowId(),
                task.runId(),
                task.visibilityTime(),
                task.payloadJson(),
                task.state(),
                task.attempt(),
                task.createdAt(),
                task.dedupeKey());
    }

    private static ShardTask withState(
            ShardTask task, ShardTaskState state, int attempt, Instant visibilityTime) {
        return new ShardTask(
                task.taskId(),
                task.shardId(),
                task.kind(),
                task.type(),
                task.namespaceId(),
                task.workflowId(),
                task.runId(),
                visibilityTime,
                task.payloadJson(),
                state,
                attempt,
                task.createdAt(),
                task.dedupeKey());
    }

    private record ExecutionKey(int shardId, UUID namespaceId, String workflowId, UUID runId) {
    }

    private record WorkflowKey(int shardId, UUID namespaceId, String workflowId) {
    }

    private record RequestKey(UUID namespaceId, String workflowId, String requestId) {
    }
}
