package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.matching.MatchingStub;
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
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.MatchingTask;
import io.fuseflow.persistence.spi.model.MatchingTask.MatchingTaskKind;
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

/**
 * Shared dependencies and common store operations for the history handlers.
 */
final class HistorySupport {

    private static final Logger log = LoggerFactory.getLogger(HistorySupport.class);

    static final long DEFAULT_START_TO_CLOSE_TIMEOUT_MS = 300_000;

    private final ExecutionStore executionStore;
    private final MetadataStore metadataStore;
    private final VisibilityStore visibilityStore;
    private final MatchingStub matching;
    private final ShardMap shardMap;
    private final ShardOwnership shards;
    private final Clock clock;

    HistorySupport(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            ShardOwnership shards,
            Clock clock) {
        this.executionStore = executionStore;
        this.metadataStore = metadataStore;
        this.visibilityStore = visibilityStore;
        this.matching = matching;
        this.shardMap = shardMap;
        this.shards = shards;
        this.clock = clock;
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

    int shardIdFor(UUID namespaceId, String workflowId) {
        return shardMap.shardIdFor(namespaceId, workflowId);
    }

    long ensureOwned(int shardId) {
        return shards.ensureOwned(shardId);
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
            return executionStore.updateExecution(request);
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

    void ackMatchingTask(TaskToken token, MatchingTaskKind kind) {
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(token.namespaceId())
                        .queueName(token.queueName())
                        .partitionKey(token.partitionKey())
                        .taskId(token.matchingTaskId())
                        .kind(kind)
                        .routingKey(token.workflowId())
                        .payloadJson("{}")
                        .build();
        try {
            matching.ack(task);
        } catch (RuntimeException e) {
            log.warn(
                    "Failed to ack matching task {}, delivery lease will expire",
                    token.matchingTaskId(),
                    e);
        }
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
