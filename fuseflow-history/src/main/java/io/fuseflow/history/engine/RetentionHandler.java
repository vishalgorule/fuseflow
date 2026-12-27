package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.ArchiveIndexRecord;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionRecord;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.VisibilityRecord;
import io.fuseflow.contracts.model.WorkflowStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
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
 * Retention timer handling: archive if enabled, delete history in bounded batches, then remove
 * the execution and visibility rows. Archive failures leave data intact for a retry.
 */
final class RetentionHandler {

    private static final Logger log = LoggerFactory.getLogger(RetentionHandler.class);

    static final int DELETE_BATCH_SIZE = 5_000;
    static final Duration DEFAULT_ALERT_WINDOW = Duration.ofMinutes(5);
    private static final int ARCHIVE_PAGE_BYTES = 1_000_000;

    private final HistorySupport support;
    private final ArchivalStore archivalStore;
    private final Clock clock;
    private final Duration alertWindow;
    private final Map<UUID, FailureState> failures = new ConcurrentHashMap<>();

    RetentionHandler(
            HistorySupport support,
            ArchivalStore archivalStore,
            Clock clock,
            Duration alertWindow) {
        this.support = support;
        this.archivalStore = archivalStore == null ? new NoopArchivalStore() : archivalStore;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        this.alertWindow = alertWindow == null ? DEFAULT_ALERT_WINDOW : alertWindow;
    }

    void handleRetentionTimer(ShardTask task) {
        purge(task.namespaceId(), task.workflowId(), task.runId(), false);
    }

    /** Deletes a closed run on operator request. Open runs are rejected. */
    void deleteClosedRun(UUID namespaceId, String workflowId, UUID runId) {
        HistorySupport.requireText(workflowId, "workflowId");
        int shardId = support.shardIdFor(namespaceId, workflowId);
        support.ensureOwned(shardId);
        UUID effectiveRunId = support.resolveRunId(shardId, namespaceId, workflowId, runId);
        ExecutionLoad load =
                support.executionStore()
                        .loadExecution(shardId, namespaceId, workflowId, effectiveRunId);
        if (load == null) {
            support.visibilityStore().delete(namespaceId, workflowId, effectiveRunId);
            throw new HistoryException(
                    HistoryException.Code.NOT_FOUND,
                    "Run not found: " + workflowId + "/" + effectiveRunId);
        }
        ExecutionRecord execution = load.execution();
        if (execution.status() == WorkflowStatus.RUNNING) {
            throw new HistoryException(
                    HistoryException.Code.FAILED_PRECONDITION,
                    "Workflow is still running; only closed runs may be deleted");
        }
        deleteInBatches(execution);
        support.visibilityStore().delete(namespaceId, workflowId, effectiveRunId);
        support.notifyHistoryChanged(namespaceId, workflowId);
        failures.remove(effectiveRunId);
    }

    /**
     * Archives (when enabled) and deletes one run. Returns false when the run is missing or open
     * and deletion was not allowed. Archive or store failures propagate so the task retries.
     */
    boolean purge(UUID namespaceId, String workflowId, UUID runId, boolean allowOpen) {
        int shardId = support.shardIdFor(namespaceId, workflowId);
        support.ensureOwned(shardId);
        ExecutionStore executionStore = support.executionStore();
        ExecutionLoad load = executionStore.loadExecution(shardId, namespaceId, workflowId, runId);
        if (load == null) {
            support.visibilityStore().delete(namespaceId, workflowId, runId);
            failures.remove(runId);
            return false;
        }
        ExecutionRecord execution = load.execution();
        if (execution.status() == WorkflowStatus.RUNNING && !allowOpen) {
            return false;
        }
        try {
            archiveIfEnabled(execution, load.snapshot());
            deleteInBatches(execution);
            support.visibilityStore().delete(namespaceId, workflowId, runId);
            support.notifyHistoryChanged(namespaceId, workflowId);
            failures.remove(runId);
            return true;
        } catch (RuntimeException e) {
            recordFailure(execution, e);
            throw e;
        }
    }

    List<RetentionAlert> activeAlerts() {
        Instant now = clock.instant();
        List<RetentionAlert> alerts = new ArrayList<>();
        for (FailureState state : failures.values()) {
            if (!now.isBefore(state.firstFailureAt.plus(alertWindow))) {
                alerts.add(
                        new RetentionAlert(
                                state.namespaceId,
                                state.workflowId,
                                state.runId,
                                state.firstFailureAt,
                                state.attempts,
                                state.lastError));
            }
        }
        return List.copyOf(alerts);
    }

    private void archiveIfEnabled(ExecutionRecord execution, ExecutionSnapshot snapshot) {
        Namespace namespace = support.metadataStore().getNamespace(execution.namespaceId());
        if (namespace == null) {
            return;
        }
        boolean archiveHistory = namespace.historyArchival();
        boolean archiveVisibility = namespace.visibilityArchival();
        if (!archiveHistory && !archiveVisibility) {
            return;
        }
        String namespaceName = namespace.name();
        String historyUri = null;
        String visibilityUri = null;
        String archivalUri = HistorySupport.blankToNull(namespace.archivalUri());
        if (archiveHistory) {
            byte[] jsonl = buildHistoryJsonl(execution, snapshot);
            historyUri =
                    archivalStore.archiveHistory(
                            execution.namespaceId(),
                            namespaceName,
                            archivalUri,
                            execution.workflowId(),
                            execution.runId(),
                            jsonl);
        }
        if (archiveVisibility) {
            visibilityUri =
                    archivalStore.archiveVisibility(
                            execution.namespaceId(),
                            namespaceName,
                            archivalUri,
                            execution.workflowId(),
                            execution.runId(),
                            visibilityRecord(execution));
        }
        support.metadataStore()
                .putArchiveIndex(
                        new ArchiveIndexRecord(
                                execution.namespaceId(),
                                execution.workflowId(),
                                execution.runId(),
                                namespaceName,
                                historyUri,
                                visibilityUri,
                                support.now()));
    }

    private void deleteInBatches(ExecutionRecord execution) {
        ExecutionStore store = support.executionStore();
        long lastEventId = Math.max(0, execution.nextEventId() - 1);
        for (long upTo = DELETE_BATCH_SIZE; upTo < lastEventId; upTo += DELETE_BATCH_SIZE) {
            store.deleteExecutionData(
                    execution.shardId(),
                    execution.namespaceId(),
                    execution.workflowId(),
                    execution.runId(),
                    upTo);
        }
        if (lastEventId > 0) {
            store.deleteExecutionData(
                    execution.shardId(),
                    execution.namespaceId(),
                    execution.workflowId(),
                    execution.runId(),
                    lastEventId);
        }
        store.deleteExecutionData(
                execution.shardId(),
                execution.namespaceId(),
                execution.workflowId(),
                execution.runId(),
                null);
    }

    private byte[] buildHistoryJsonl(ExecutionRecord execution, ExecutionSnapshot snapshot) {
        ExecutionStore store = support.executionStore();
        long lastEventId = Math.max(0, execution.nextEventId() - 1);
        StringBuilder jsonl = new StringBuilder();
        long from = 1;
        while (from <= lastEventId) {
            List<HistoryEvent> events =
                    store.getHistory(
                            execution.shardId(),
                            execution.namespaceId(),
                            execution.workflowId(),
                            execution.runId(),
                            from,
                            lastEventId,
                            ARCHIVE_PAGE_BYTES);
            if (events == null || events.isEmpty()) {
                break;
            }
            for (HistoryEvent event : events) {
                Map<String, Object> line = new LinkedHashMap<>();
                line.put("eventId", event.eventId());
                line.put("eventTime", event.eventTime().toString());
                line.put("eventType", event.eventType());
                line.put("data", Json.readValue(event.dataJson()));
                jsonl.append(Json.write(line)).append('\n');
            }
            long last = events.get(events.size() - 1).eventId();
            if (last >= lastEventId) {
                break;
            }
            from = last + 1;
        }
        if (snapshot != null) {
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("snapshotEventId", snapshot.snapshotEventId());
            line.put("snapshot", Json.readValue(snapshot.stateJson()));
            jsonl.append(Json.write(line)).append('\n');
        }
        return jsonl.toString().getBytes(StandardCharsets.UTF_8);
    }

    private VisibilityRecord visibilityRecord(ExecutionRecord execution) {
        return VisibilityRecord.builder()
                .namespaceId(execution.namespaceId())
                .workflowId(execution.workflowId())
                .runId(execution.runId())
                .workflowType(execution.workflowType())
                .taskQueue(execution.taskQueue())
                .status(execution.status())
                .startTime(execution.startTime())
                .closeTime(execution.closeTime())
                .executionTime(execution.executionTime())
                .historyLength(Math.max(0, execution.nextEventId() - 1))
                .memoJson(execution.memoJson())
                .parentWorkflowId(execution.parentWorkflowId())
                .rootWorkflowId(execution.rootWorkflowId())
                .updateTime(support.now())
                .build();
    }

    private void recordFailure(ExecutionRecord execution, RuntimeException e) {
        Instant now = clock.instant();
        FailureState state =
                failures.compute(
                        execution.runId(),
                        (runId, existing) -> {
                            if (existing == null) {
                                return new FailureState(
                                        execution.namespaceId(),
                                        execution.workflowId(),
                                        runId,
                                        now,
                                        1,
                                        e.getMessage(),
                                        false);
                            }
                            return new FailureState(
                                    existing.namespaceId,
                                    existing.workflowId,
                                    existing.runId,
                                    existing.firstFailureAt,
                                    existing.attempts + 1,
                                    e.getMessage(),
                                    existing.alerted);
                        });
        if (!state.alerted && !now.isBefore(state.firstFailureAt.plus(alertWindow))) {
            state.alerted = true;
            log.error(
                    "Archival failure alert: runbook=docs/runbooks.md#retention-deletion-paused-by-archive-failure"
                            + " namespace={} workflow={} run={} failed {}"
                            + " time(s) since {}; last error: {}",
                    state.namespaceId,
                    state.workflowId,
                    state.runId,
                    state.attempts,
                    state.firstFailureAt,
                    state.lastError);
        } else {
            log.warn(
                    "Retention failed for run {}; deletion postponed: {}",
                    execution.runId(),
                    e.getMessage());
        }
    }

    private static final class FailureState {
        private final UUID namespaceId;
        private final String workflowId;
        private final UUID runId;
        private final Instant firstFailureAt;
        private final int attempts;
        private final String lastError;
        private volatile boolean alerted;

        private FailureState(
                UUID namespaceId,
                String workflowId,
                UUID runId,
                Instant firstFailureAt,
                int attempts,
                String lastError,
                boolean alerted) {
            this.namespaceId = namespaceId;
            this.workflowId = workflowId;
            this.runId = runId;
            this.firstFailureAt = firstFailureAt;
            this.attempts = attempts;
            this.lastError = lastError;
            this.alerted = alerted;
        }
    }
}
