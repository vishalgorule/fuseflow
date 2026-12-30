package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ExecutionUpdateResult;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Shared dependencies and common store operations for the history handlers.
 */
final class HistorySupport {

    private static final Logger log = LoggerFactory.getLogger(HistorySupport.class);

    static final long DEFAULT_START_TO_CLOSE_TIMEOUT_MS = 300_000;
    static final long DEFAULT_WORKFLOW_TASK_TIMEOUT_MS = 10_000;
    static final long DEFAULT_STICKY_TIMEOUT_MS = 5_000;
    static final int DEFAULT_RETRY_MAX_ATTEMPTS = 3;
    static final long DEFAULT_RETRY_INITIAL_INTERVAL_MS = 1_000;
    static final double DEFAULT_RETRY_BACKOFF_COEFFICIENT = 2.0;
    static final long DEFAULT_RETRY_MAX_INTERVAL_MS = 60_000;
    static final long WORKFLOW_TASK_RETRY_BASE_MS = 1_000;
    static final long MAX_WORKFLOW_TASK_RETRY_MS = 60_000;
    static final long MAX_READY_BACKLOG_PER_PARTITION = 100_000;

    record RetryPolicy(
            int maxAttempts,
            long initialIntervalMs,
            double backoffCoefficient,
            long maxIntervalMs) {

        static RetryPolicy defaultPolicy() {
            return new RetryPolicy(
                    DEFAULT_RETRY_MAX_ATTEMPTS,
                    DEFAULT_RETRY_INITIAL_INTERVAL_MS,
                    DEFAULT_RETRY_BACKOFF_COEFFICIENT,
                    DEFAULT_RETRY_MAX_INTERVAL_MS);
        }
    }

    private final ExecutionStore executionStore;
    private final MetadataStore metadataStore;
    private final VisibilityStore visibilityStore;
    private final MatchingStub matching;
    private final ShardMap shardMap;
    private final ShardOwnership shards;
    private final Clock clock;
    private final Duration retentionOverride;
    private final Map<String, Object> historyWaitLocks = new ConcurrentHashMap<>();

    HistorySupport(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            ShardOwnership shards,
            Clock clock) {
        this(executionStore, metadataStore, visibilityStore, matching, shardMap, shards, clock, null);
    }

    HistorySupport(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            ShardOwnership shards,
            Clock clock,
            Duration retentionOverride) {
        this.executionStore = executionStore;
        this.metadataStore = metadataStore;
        this.visibilityStore = visibilityStore;
        this.matching = matching;
        this.shardMap = shardMap;
        this.shards = shards;
        this.clock = clock;
        this.retentionOverride = retentionOverride;
    }

    ExecutionStore executionStore() {
        return executionStore;
    }

    MetadataStore metadataStore() {
        return metadataStore;
    }

    VisibilityStore visibilityStore() {
        return visibilityStore;
    }

    MatchingStub matching() {
        return matching;
    }

    ShardOwnership shards() {
        return shards;
    }

    Instant now() {
        return clock.instant();
    }

    Integer retentionDaysFor(ExecutionRecord execution) {
        io.fuseflow.persistence.spi.model.Namespace namespace =
                metadataStore.getNamespace(execution.namespaceId());
        if (namespace != null) {
            return namespace.retentionDays();
        }
        return execution.retentionDays();
    }

    long retentionMillis(ExecutionRecord execution) {
        if (retentionOverride != null) {
            return Math.max(0, retentionOverride.toMillis());
        }
        Integer days = retentionDaysFor(execution);
        long effectiveDays = days == null ? 30 : Math.max(0, days);
        return effectiveDays * 86_400_000L;
    }

    static ShardTask retentionTask(ExecutionRecord execution, Instant now, long retentionMs) {
        return ShardTask.builder()
                .shardId(execution.shardId())
                .kind(ShardTaskKind.TIMER)
                .type(EventTypes.SHARD_TASK_RETENTION)
                .namespaceId(execution.namespaceId())
                .workflowId(execution.workflowId())
                .runId(execution.runId())
                .visibilityTime(now.plusMillis(Math.max(0, retentionMs)))
                .payloadJson("{}")
                .createdAt(now)
                .dedupeKey("timer:retention:" + execution.runId())
                .build();
    }

    int shardIdFor(UUID namespaceId, String workflowId) {
        return shardMap.shardIdFor(namespaceId, workflowId);
    }

    long ensureOwned(int shardId) {
        return shards.ensureOwned(shardId);
    }

    /**
     * Returns the current active owner node id when the shard is owned by a peer node.
     */
    String remoteOwnerId(int shardId) {
        ShardState state = executionStore.getShardState(shardId);
        if (state == null
                || state.ownerId() == null
                || state.ownerId().equals(shards.nodeId())) {
            return null;
        }
        if (state.leaseExpiresAt() != null
                && !state.leaseExpiresAt().isAfter(clock.instant())) {
            return null;
        }
        return state.ownerId();
    }

    UUID resolveRunId(int shardId, UUID namespaceId, String workflowId, UUID runId) {
        if (runId != null) {
            return runId;
        }
        CurrentExecution current =
                executionStore.getCurrentExecution(shardId, namespaceId, workflowId);
        if (current == null) {
            throw new HistoryException(Code.NOT_FOUND, "Workflow not found: " + workflowId);
        }
        return current.runId();
    }

    LoadedExecution load(int shardId, UUID namespaceId, String workflowId, UUID runId) {
        ExecutionLoad load = executionStore.loadExecution(shardId, namespaceId, workflowId, runId);
        if (load == null) {
            throw new HistoryException(
                    Code.NOT_FOUND, "Run not found: " + workflowId + "/" + runId);
        }
        return new LoadedExecution(shardId, load.execution(), WorkflowState.from(load));
    }

    ExecutionUpdateRequest.Builder updateBuilder(
            int shardId, long rangeId, ExecutionRecord execution) {
        return ExecutionUpdateRequest.builder()
                .shardId(shardId)
                .rangeId(rangeId)
                .namespaceId(execution.namespaceId())
                .workflowId(execution.workflowId())
                .runId(execution.runId())
                .expectedNextEventId(execution.nextEventId())
                .expectedRecordVersion(execution.dbRecordVersion());
    }

    ExecutionUpdateResult apply(ExecutionUpdateRequest request) {
        try {
            ExecutionUpdateRequest effective = request;
            if (request.buildId() == null) {
                String eventBuildId = eventBuildId(request.events());
                if (eventBuildId != null) {
                    effective = request.withBuildId(eventBuildId);
                }
            }
            ExecutionUpdateResult result = executionStore.updateExecution(effective);
            notifyHistoryChanged(effective.namespaceId(), effective.workflowId());
            return result;
        } catch (StoreException.Fenced e) {
            shards.release(request.shardId());
            throw new HistoryException(Code.OWNER_MISMATCH, e.getMessage());
        } catch (StoreException.Conflict e) {
            throw new HistoryException(Code.UNAVAILABLE, "Concurrent update: " + e.getMessage());
        } catch (StoreException.NotFound e) {
            throw new HistoryException(Code.NOT_FOUND, e.getMessage());
        } catch (StoreException.InvalidArgument e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, e.getMessage());
        }
    }

    private static String eventBuildId(List<HistoryEvent> events) {
        String buildId = null;
        for (HistoryEvent event : events) {
            if (!EventTypes.WORKFLOW_EXECUTION_STARTED.equals(event.eventType())
                    && !EventTypes.WORKFLOW_TASK_SCHEDULED.equals(event.eventType())) {
                continue;
            }
            Map<String, Object> data = Json.readMap(event.dataJson());
            String value = Json.string(data, HistoryFields.BUILD_ID);
            if (value != null && !value.isBlank()) {
                buildId = value;
            }
        }
        return buildId;
    }

    Object historyWaitLock(UUID namespaceId, String workflowId) {
        return historyWaitLocks.computeIfAbsent(
                namespaceId + "|" + workflowId, ignored -> new Object());
    }

    void notifyHistoryChanged(UUID namespaceId, String workflowId) {
        Object lock = historyWaitLock(namespaceId, workflowId);
        synchronized (lock) {
            lock.notifyAll();
        }
    }

    void ackMatchingTask(TaskToken token, MatchingTaskKind kind) {
        if (token.matchingTaskId() == null) {
            return;
        }
        ackMatchingTask(
                token.namespaceId(),
                token.workflowId(),
                token.matchingTaskId(),
                token.queueName(),
                token.partitionKey(),
                kind);
    }

    void ackMatchingTask(
            UUID namespaceId,
            String workflowId,
            UUID matchingTaskId,
            String queueName,
            String partitionKey,
            MatchingTaskKind kind) {
        if (matchingTaskId == null || queueName == null || partitionKey == null) {
            return;
        }
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(namespaceId)
                        .queueName(queueName)
                        .partitionKey(partitionKey)
                        .taskId(matchingTaskId)
                        .kind(kind)
                        .routingKey(workflowId)
                        .payloadJson("{}")
                        .build();
        try {
            matching.ack(task);
        } catch (RuntimeException e) {
            log.warn(
                    "Failed to ack matching task {}, delivery lease will expire",
                    matchingTaskId,
                    e);
        }
    }

    static UUID workflowTaskId(UUID runId, long scheduledEventId, int attempt) {
        return UUID.nameUUIDFromBytes(
                ("workflow-task:" + runId + ":" + scheduledEventId + ":" + attempt)
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    static UUID activityTaskId(UUID runId, long scheduledEventId, int attempt) {
        return UUID.nameUUIDFromBytes(
                ("activity-task:" + runId + ":" + scheduledEventId + ":" + attempt)
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    static ShardTask visibilityCloseTask(ExecutionRecord execution, Instant now, long eventId) {
        return ShardTask.builder()
                .shardId(execution.shardId())
                .kind(ShardTaskKind.VISIBILITY)
                .type(EventTypes.SHARD_TASK_VISIBILITY_UPSERT)
                .namespaceId(execution.namespaceId())
                .workflowId(execution.workflowId())
                .runId(execution.runId())
                .visibilityTime(now)
                .payloadJson("{}")
                .createdAt(now)
                .dedupeKey("vis:" + execution.runId() + ":close:" + eventId)
                .build();
    }

    static ShardTask replicationTask(
            ExecutionRecord execution, List<HistoryEvent> events, Instant now) {
        return replicationTask(
                execution.shardId(),
                execution.namespaceId(),
                execution.workflowId(),
                execution.runId(),
                events,
                now);
    }

    static ShardTask replicationTask(
            int shardId,
            UUID namespaceId,
            String workflowId,
            UUID runId,
            List<HistoryEvent> events,
            Instant now) {
        long firstEventId = events.get(0).eventId();
        long lastEventId = events.get(events.size() - 1).eventId();
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put(HistoryFields.NAMESPACE_ID, namespaceId.toString());
        payload.put(HistoryFields.WORKFLOW_ID, workflowId);
        payload.put(HistoryFields.RUN_ID, runId.toString());
        List<Map<String, Object>> batch = new ArrayList<>();
        for (HistoryEvent event : events) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("eventId", event.eventId());
            item.put("eventTime", event.eventTime().toString());
            item.put("eventType", event.eventType());
            item.put("data", Json.readValue(event.dataJson()));
            batch.add(item);
        }
        payload.put(HistoryFields.EVENTS, batch);
        return ShardTask.builder()
                .shardId(shardId)
                .kind(ShardTaskKind.REPLICATION)
                .type(EventTypes.SHARD_TASK_REPLICATION_RECORD)
                .namespaceId(namespaceId)
                .workflowId(workflowId)
                .runId(runId)
                .visibilityTime(now)
                .payloadJson(Json.write(payload))
                .createdAt(now)
                .dedupeKey("repl:" + runId + ":" + firstEventId + ":" + lastEventId)
                .build();
    }

    static RetryPolicy parseRetryPolicy(String json) {
        if (json == null || json.isBlank()) {
            return RetryPolicy.defaultPolicy();
        }
        try {
            Map<String, Object> map = Json.readMap(json);
            int maxAttempts =
                    intField(
                            map,
                            DEFAULT_RETRY_MAX_ATTEMPTS,
                            "maxAttempts",
                            "maximumAttempts");
            long initial =
                    longField(
                            map,
                            DEFAULT_RETRY_INITIAL_INTERVAL_MS,
                            "initialIntervalMs",
                            "initialInterval");
            double coefficient =
                    doubleField(
                            map,
                            DEFAULT_RETRY_BACKOFF_COEFFICIENT,
                            "backoffCoefficient");
            long maxInterval =
                    longField(
                            map,
                            DEFAULT_RETRY_MAX_INTERVAL_MS,
                            "maxIntervalMs",
                            "maximumIntervalMs",
                            "maximumInterval");
            if (maxAttempts < 0) {
                maxAttempts = 0;
            }
            if (initial <= 0) {
                initial = DEFAULT_RETRY_INITIAL_INTERVAL_MS;
            }
            if (coefficient < 1.0) {
                coefficient = 1.0;
            }
            if (maxInterval <= 0) {
                maxInterval = DEFAULT_RETRY_MAX_INTERVAL_MS;
            }
            return new RetryPolicy(maxAttempts, initial, coefficient, maxInterval);
        } catch (RuntimeException e) {
            return RetryPolicy.defaultPolicy();
        }
    }

    /**
     * Returns the retry delay for a failed attempt, or null when no retry should happen.
     * A maxAttempts value of 0 means unlimited retries.
     */
    static Long retryDelayMs(RetryPolicy policy, int failedAttempt, boolean nonRetryable) {
        if (nonRetryable) {
            return null;
        }
        if (policy.maxAttempts() > 0 && failedAttempt >= policy.maxAttempts()) {
            return null;
        }
        double delay =
                policy.initialIntervalMs()
                        * Math.pow(
                                policy.backoffCoefficient(),
                                Math.max(0, failedAttempt - 1));
        long millis = (long) Math.ceil(delay);
        if (millis > policy.maxIntervalMs()) {
            millis = policy.maxIntervalMs();
        }
        return Math.max(0, millis);
    }

    static boolean isNonRetryableFailure(Object failure) {
        if (failure instanceof Map<?, ?> map) {
            Object nonRetryable = map.get("nonRetryable");
            if (nonRetryable instanceof Boolean value && value) {
                return true;
            }
            Object retryable = map.get("retryable");
            if (retryable instanceof Boolean value && !value) {
                return true;
            }
        }
        return false;
    }

    static long workflowTaskRetryDelayMs(int failedAttempt) {
        long delay = WORKFLOW_TASK_RETRY_BASE_MS;
        for (int i = 1; i < failedAttempt && delay < MAX_WORKFLOW_TASK_RETRY_MS; i++) {
            delay *= 2;
        }
        return Math.min(delay, MAX_WORKFLOW_TASK_RETRY_MS);
    }

    static ShardTask timerTask(
            ExecutionRecord execution,
            String type,
            Instant fireAt,
            Instant now,
            String dedupeKey,
            Map<String, Object> payload) {
        return ShardTask.builder()
                .shardId(execution.shardId())
                .kind(ShardTaskKind.TIMER)
                .type(type)
                .namespaceId(execution.namespaceId())
                .workflowId(execution.workflowId())
                .runId(execution.runId())
                .visibilityTime(fireAt)
                .payloadJson(Json.write(payload))
                .createdAt(now)
                .dedupeKey(dedupeKey)
                .build();
    }

    private static int intField(Map<String, Object> map, int defaultValue, String... keys) {
        for (String key : keys) {
            if (map.containsKey(key)) {
                return Json.intValue(map, key, defaultValue);
            }
        }
        return defaultValue;
    }

    private static long longField(Map<String, Object> map, long defaultValue, String... keys) {
        for (String key : keys) {
            if (map.containsKey(key)) {
                return Json.longValue(map, key, defaultValue);
            }
        }
        return defaultValue;
    }

    private static double doubleField(
            Map<String, Object> map, double defaultValue, String... keys) {
        for (String key : keys) {
            Object value = map.get(key);
            if (value instanceof Number number) {
                return number.doubleValue();
            }
            if (value instanceof String text) {
                try {
                    return Double.parseDouble(text);
                } catch (NumberFormatException ignored) {
                    return defaultValue;
                }
            }
        }
        return defaultValue;
    }

    static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Missing required field: " + field);
        }
    }

    static long lastEventId(List<HistoryEvent> events) {
        if (events.isEmpty()) {
            throw new IllegalArgumentException("events must not be empty");
        }
        return events.get(events.size() - 1).eventId();
    }

    static long deadlineNanos(Duration timeout) {
        long millis = timeout == null ? 0 : Math.max(0, timeout.toMillis());
        return System.nanoTime() + millis * 1_000_000L;
    }

    static Duration remaining(long deadlineNanos) {
        long nanos = deadlineNanos - System.nanoTime();
        return nanos <= 0 ? Duration.ZERO : Duration.ofNanos(nanos);
    }
}
