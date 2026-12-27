package io.fuseflow.api.schedule;

import io.fuseflow.api.support.SystemNamespaces;
import io.fuseflow.api.client.HistoryClient;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.SignalWorkflowRequest;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Schedule;
import io.fuseflow.persistence.spi.model.ScheduleRun;
import io.fuseflow.sdk.schedule.ScheduleSpec;

import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Schedule registry and control plane. Definition state lives in metadata tables; firing runs in
 * the ScheduleWorkflow system workflow in fuseflow-system.
 */
@Service
public class ScheduleManager {

    private static final Pattern SCHEDULE_ID_PATTERN =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final long DEFAULT_CATCH_UP_WINDOW_MS = 3_600_000L;
    private static final Duration TRIGGER_WAIT = Duration.ofSeconds(10);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final int MAX_BACKFILL_FIRES = 1_000;
    private static final int DEFAULT_DESCRIBE_RUNS = 20;

    private final MetadataStore metadataStore;
    private final HistoryClient historyClient;
    private final Clock clock;

    public ScheduleManager(
            MetadataStore metadataStore, HistoryClient historyClient, Clock clock) {
        this.metadataStore = metadataStore;
        this.historyClient = historyClient;
        this.clock = clock;
    }

    public ScheduleView create(
            String namespaceName,
            String scheduleId,
            Map<String, Object> spec,
            Map<String, Object> action,
            String overlapPolicy,
            Long catchUpWindowMs,
            Long jitterMs,
            Boolean paused) {
        Namespace namespace = requireNamespace(namespaceName);
        validateScheduleId(scheduleId);
        Normalized normalized =
                normalize(
                        namespace,
                        scheduleId,
                        spec,
                        action,
                        overlapPolicy,
                        catchUpWindowMs == null ? DEFAULT_CATCH_UP_WINDOW_MS : catchUpWindowMs,
                        jitterMs == null ? 0L : jitterMs);
        boolean isPaused = Boolean.TRUE.equals(paused);
        Instant now = clock.instant();
        Instant nextFire =
                isPaused ? null : normalized.spec().nextFireAfter(now);
        Schedule schedule =
                Schedule.builder()
                        .namespaceId(namespace.namespaceId())
                        .scheduleId(scheduleId)
                        .specJson(Json.write(normalized.specMap()))
                        .actionJson(Json.write(normalized.actionMap()))
                        .overlapPolicy(normalized.overlapPolicy())
                        .catchUpWindowMs(normalized.catchUpWindowMs())
                        .jitterMs(normalized.jitterMs())
                        .paused(isPaused)
                        .nextFireTime(nextFire)
                        .lastFireTime(null)
                        .version(0)
                        .createdAt(now)
                        .updatedAt(now)
                        .build();
        Schedule created;
        try {
            created = metadataStore.createSchedule(schedule);
        } catch (StoreException.AlreadyExists e) {
            throw new HistoryException(Code.ALREADY_EXISTS, e.getMessage());
        }
        startScheduleWorkflow(created);
        return new ScheduleView(created, List.of());
    }

    public ScheduleView describe(String namespaceName, String scheduleId, int runLimit) {
        Namespace namespace = requireNamespace(namespaceName);
        Schedule schedule = requireSchedule(namespace.namespaceId(), scheduleId);
        int limit = runLimit <= 0 ? DEFAULT_DESCRIBE_RUNS : Math.min(runLimit, 500);
        return new ScheduleView(
                schedule,
                metadataStore.listScheduleRuns(namespace.namespaceId(), scheduleId, limit));
    }

    public List<Schedule> list(String namespaceName) {
        Namespace namespace = requireNamespace(namespaceName);
        return metadataStore.listSchedules(namespace.namespaceId());
    }

    public Schedule update(
            String namespaceName,
            String scheduleId,
            Map<String, Object> spec,
            Map<String, Object> action,
            String overlapPolicy,
            Long catchUpWindowMs,
            Long jitterMs,
            Long expectedVersion) {
        Namespace namespace = requireNamespace(namespaceName);
        Schedule existing = requireSchedule(namespace.namespaceId(), scheduleId);
        checkVersion(existing, expectedVersion);
        Map<String, Object> mergedSpec =
                spec != null ? spec : Json.readMap(existing.specJson());
        Map<String, Object> mergedAction =
                action != null ? action : Json.readMap(existing.actionJson());
        Normalized normalized =
                normalize(
                        namespace,
                        scheduleId,
                        mergedSpec,
                        mergedAction,
                        overlapPolicy == null ? existing.overlapPolicy() : overlapPolicy,
                        catchUpWindowMs == null
                                ? existing.catchUpWindowMs()
                                : catchUpWindowMs,
                        jitterMs == null ? existing.jitterMs() : jitterMs);
        Instant now = clock.instant();
        Instant nextFire =
                existing.paused() ? null : normalized.spec().nextFireAfter(now);
        Schedule updatedDef =
                Schedule.builder()
                        .namespaceId(existing.namespaceId())
                        .scheduleId(existing.scheduleId())
                        .specJson(Json.write(normalized.specMap()))
                        .actionJson(Json.write(normalized.actionMap()))
                        .overlapPolicy(normalized.overlapPolicy())
                        .catchUpWindowMs(normalized.catchUpWindowMs())
                        .jitterMs(normalized.jitterMs())
                        .paused(existing.paused())
                        .nextFireTime(nextFire)
                        .lastFireTime(existing.lastFireTime())
                        .version(existing.version())
                        .createdAt(existing.createdAt())
                        .updatedAt(now)
                        .build();
        Schedule saved;
        try {
            saved = metadataStore.updateSchedule(updatedDef, existing.version());
        } catch (StoreException.Conflict e) {
            throw new HistoryException(Code.FAILED_PRECONDITION, e.getMessage());
        } catch (StoreException.NotFound e) {
            throw new HistoryException(Code.NOT_FOUND, e.getMessage());
        }
        sendCommand(saved, command("update", saved));
        return saved;
    }

    public Schedule patch(
            String namespaceName,
            String scheduleId,
            Map<String, Object> spec,
            Map<String, Object> action,
            String overlapPolicy,
            Long catchUpWindowMs,
            Long jitterMs,
            Long expectedVersion) {
        return update(
                namespaceName,
                scheduleId,
                spec,
                action,
                overlapPolicy,
                catchUpWindowMs,
                jitterMs,
                expectedVersion);
    }

    public Schedule pause(String namespaceName, String scheduleId) {
        Namespace namespace = requireNamespace(namespaceName);
        Schedule existing = requireSchedule(namespace.namespaceId(), scheduleId);
        if (existing.paused()) {
            return existing;
        }
        Instant now = clock.instant();
        Schedule paused =
                copy(existing, true, existing.lastFireTime(), null, now);
        Schedule saved = saveConditional(paused, existing.version());
        sendCommand(saved, command("pause", saved));
        return saved;
    }

    public Schedule unpause(String namespaceName, String scheduleId) {
        Namespace namespace = requireNamespace(namespaceName);
        Schedule existing = requireSchedule(namespace.namespaceId(), scheduleId);
        if (!existing.paused()) {
            return existing;
        }
        Instant now = clock.instant();
        ScheduleSpec spec = ScheduleSpec.fromMap(Json.readMap(existing.specJson()));
        Instant next = spec.nextFireAfter(now);
        Schedule unpaused = copy(existing, false, existing.lastFireTime(), next, now);
        Schedule saved = saveConditional(unpaused, existing.version());
        sendCommand(saved, command("unpause", saved));
        return saved;
    }

    public void delete(String namespaceName, String scheduleId) {
        Namespace namespace = requireNamespace(namespaceName);
        Schedule existing = metadataStore.getSchedule(namespace.namespaceId(), scheduleId);
        if (existing == null) {
            throw new HistoryException(Code.NOT_FOUND, "Schedule not found: " + scheduleId);
        }
        trySignalWithRetry(existing, command("delete", existing));
        terminateScheduleWorkflow(scheduleId, "Schedule deleted");
        metadataStore.deleteScheduleRuns(namespace.namespaceId(), scheduleId);
        metadataStore.deleteSchedule(namespace.namespaceId(), scheduleId);
    }

    public TriggerResult trigger(
            String namespaceName, String scheduleId, String triggerId, String fireTime) {
        return trigger(namespaceName, scheduleId, triggerId, parseInstant(fireTime));
    }

    public TriggerResult trigger(
            String namespaceName, String scheduleId, String triggerId, Instant fireTime) {
        Namespace namespace = requireNamespace(namespaceName);
        Schedule schedule = requireSchedule(namespace.namespaceId(), scheduleId);
        String effectiveTriggerId =
                triggerId == null || triggerId.isBlank()
                        ? UUID.randomUUID().toString()
                        : triggerId.trim();
        String fireKey = "trigger:" + effectiveTriggerId;
        ScheduleRun existingRun =
                metadataStore.getScheduleRun(
                        namespace.namespaceId(), scheduleId, fireKey);
        if (existingRun != null) {
            return new TriggerResult(
                    existingRun.workflowId(), existingRun.runId(), existingRun.outcome());
        }
        Instant when = fireTime == null ? clock.instant() : fireTime;
        Map<String, Object> cmd = command("trigger", schedule);
        cmd.put("triggerId", effectiveTriggerId);
        cmd.put("fireKey", fireKey);
        cmd.put("fireTimeMs", when.toEpochMilli());
        sendCommand(schedule, cmd);
        ScheduleRun run =
                waitForRun(namespace.namespaceId(), scheduleId, fireKey, TRIGGER_WAIT);
        if (run == null) {
            return new TriggerResult(null, null, "PENDING");
        }
        return new TriggerResult(run.workflowId(), run.runId(), run.outcome());
    }

    public BackfillResult backfill(
            String namespaceName,
            String scheduleId,
            String startTime,
            String endTime,
            Integer maxFires) {
        return backfill(
                namespaceName, scheduleId, parseInstant(startTime), parseInstant(endTime), maxFires);
    }

    public BackfillResult backfill(
            String namespaceName,
            String scheduleId,
            Instant startTime,
            Instant endTime,
            Integer maxFires) {
        Namespace namespace = requireNamespace(namespaceName);
        Schedule schedule = requireSchedule(namespace.namespaceId(), scheduleId);
        if (startTime == null || endTime == null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "startTime and endTime are required");
        }
        if (endTime.isBefore(startTime)) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "endTime must not be before startTime");
        }
        Instant now = clock.instant();
        Instant windowStart = now.minusMillis(schedule.catchUpWindowMs());
        if (startTime.isBefore(windowStart)) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT,
                    "Backfill startTime is outside the catch-up window");
        }
        int limit =
                maxFires == null ? 100 : Math.max(1, Math.min(maxFires, MAX_BACKFILL_FIRES));
        ScheduleSpec spec = ScheduleSpec.fromMap(Json.readMap(schedule.specJson()));
        List<Long> fireTimes = new ArrayList<>();
        Instant cursor = spec.nextFireAfter(startTime.minusMillis(1));
        while (cursor != null && !cursor.isAfter(endTime) && fireTimes.size() < limit) {
            if (!cursor.isBefore(startTime)) {
                fireTimes.add(cursor.toEpochMilli());
            }
            Instant next = spec.nextFireAfter(cursor);
            if (next == null || !next.isAfter(cursor)) {
                break;
            }
            cursor = next;
        }
        if (fireTimes.isEmpty()) {
            return new BackfillResult(0, 0, 0);
        }
        Map<String, Object> cmd = command("backfill", schedule);
        cmd.put("fireTimesMs", fireTimes);
        sendCommand(schedule, cmd);
        int started = 0;
        int skipped = 0;
        Instant deadline = clock.instant().plus(TRIGGER_WAIT);
        for (Long fireMs : fireTimes) {
            ScheduleRun run =
                    waitForRun(
                            namespace.namespaceId(),
                            scheduleId,
                            "fire:" + fireMs,
                            Duration.between(clock.instant(), deadline));
            if (run == null) {
                break;
            }
            if ("STARTED".equals(run.outcome())) {
                started++;
            } else {
                skipped++;
            }
        }
        return new BackfillResult(fireTimes.size(), started, skipped);
    }

    private ScheduleRun waitForRun(
            UUID namespaceId, String scheduleId, String fireKey, Duration timeout) {
        Instant deadline = clock.instant().plus(timeout);
        while (true) {
            ScheduleRun run = metadataStore.getScheduleRun(namespaceId, scheduleId, fireKey);
            if (run != null) {
                return run;
            }
            if (!clock.instant().isBefore(deadline)) {
                return null;
            }
            try {
                Thread.sleep(POLL_INTERVAL.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
    }

    private void startScheduleWorkflow(Schedule schedule) {
        StartWorkflowRequest request = workflowStartRequest(schedule);
        try {
            historyClient.startWorkflow(request);
        } catch (HistoryException e) {
            if (e.code() == Code.ALREADY_EXISTS) {
                trySignal(schedule, command("refresh", schedule));
                return;
            }
            throw e;
        }
    }

    private void sendCommand(Schedule schedule, Map<String, Object> command) {
        for (int attempt = 0; ; attempt++) {
            try {
                historyClient.signalWithStart(workflowStartRequest(schedule), "command", command);
                return;
            } catch (HistoryException e) {
                if (e.code() != Code.UNAVAILABLE || attempt >= 5) {
                    throw e;
                }
                sleepBriefly();
            }
        }
    }

    private void trySignal(Schedule schedule, Map<String, Object> command) {
        Namespace system = SystemNamespaces.ensure(metadataStore, clock);
        try {
            historyClient.signalWorkflow(
                    new SignalWorkflowRequest(
                            system.namespaceId(),
                            scheduleWorkflowId(schedule.scheduleId()),
                            null,
                            "command",
                            command,
                            null,
                            "fuseflow-api"));
        } catch (HistoryException e) {
            if (e.code() != Code.NOT_FOUND && e.code() != Code.FAILED_PRECONDITION) {
                throw e;
            }
        }
    }

    private void trySignalWithRetry(Schedule schedule, Map<String, Object> command) {
        for (int attempt = 0; ; attempt++) {
            try {
                trySignal(schedule, command);
                return;
            } catch (HistoryException e) {
                if (e.code() != Code.UNAVAILABLE || attempt >= 5) {
                    throw e;
                }
                sleepBriefly();
            }
        }
    }

    private static void sleepBriefly() {
        try {
            Thread.sleep(50);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void terminateScheduleWorkflow(String scheduleId, String reason) {
        Namespace system = SystemNamespaces.ensure(metadataStore, clock);
        for (int attempt = 0; ; attempt++) {
            try {
                historyClient.terminateWorkflow(
                        system.namespaceId(),
                        scheduleWorkflowId(scheduleId),
                        null,
                        reason,
                        null,
                        "fuseflow-api");
                return;
            } catch (HistoryException e) {
                if (e.code() == Code.NOT_FOUND || e.code() == Code.FAILED_PRECONDITION) {
                    return;
                }
                if (e.code() != Code.UNAVAILABLE || attempt >= 5) {
                    return;
                }
                sleepBriefly();
            }
        }
    }

    private StartWorkflowRequest workflowStartRequest(Schedule schedule) {
        Namespace system = SystemNamespaces.ensure(metadataStore, clock);
        Namespace scheduleNamespace = metadataStore.getNamespace(schedule.namespaceId());
        if (scheduleNamespace == null) {
            throw new HistoryException(
                    Code.NOT_FOUND, "Namespace not found for schedule: " + schedule.scheduleId());
        }
        Map<String, Object> input = workflowInput(schedule, scheduleNamespace);
        return StartWorkflowRequest.builder()
                .namespaceId(system.namespaceId())
                .workflowId(scheduleWorkflowId(schedule.scheduleId()))
                .workflowType("ScheduleWorkflow")
                .taskQueue(SystemNamespaces.SYSTEM_TASK_QUEUE)
                .input(input)
                .workflowTaskTimeoutMs(10_000)
                .identity("fuseflow-api")
                .build();
    }

    private static Map<String, Object> workflowInput(Schedule schedule, Namespace namespace) {
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("scheduleId", schedule.scheduleId());
        input.put("scheduleNamespaceId", namespace.namespaceId().toString());
        input.put("scheduleNamespace", namespace.name());
        input.put("spec", Json.readMap(schedule.specJson()));
        input.put("action", Json.readMap(schedule.actionJson()));
        input.put("overlapPolicy", schedule.overlapPolicy());
        input.put("catchUpWindowMs", schedule.catchUpWindowMs());
        input.put("jitterMs", schedule.jitterMs());
        input.put("paused", schedule.paused());
        if (schedule.lastFireTime() != null) {
            input.put("lastFireTimeMs", schedule.lastFireTime().toEpochMilli());
        }
        if (schedule.nextFireTime() != null) {
            input.put("nextFireTimeMs", schedule.nextFireTime().toEpochMilli());
        }
        return input;
    }

    private Map<String, Object> command(String type, Schedule schedule) {
        Map<String, Object> command = new LinkedHashMap<>();
        command.put("type", type);
        Namespace namespace = metadataStore.getNamespace(schedule.namespaceId());
        if (namespace != null) {
            command.put("schedule", workflowInput(schedule, namespace));
        } else {
            command.put("scheduleId", schedule.scheduleId());
        }
        return command;
    }

    public static String scheduleWorkflowId(String scheduleId) {
        return "schedule/" + scheduleId;
    }

    private Schedule saveConditional(Schedule schedule, long expectedVersion) {
        try {
            return metadataStore.updateSchedule(schedule, expectedVersion);
        } catch (StoreException.Conflict e) {
            throw new HistoryException(Code.FAILED_PRECONDITION, e.getMessage());
        } catch (StoreException.NotFound e) {
            throw new HistoryException(Code.NOT_FOUND, e.getMessage());
        }
    }

    private static Schedule copy(
            Schedule existing, boolean paused, Instant lastFire, Instant nextFire, Instant now) {
        return Schedule.builder()
                .namespaceId(existing.namespaceId())
                .scheduleId(existing.scheduleId())
                .specJson(existing.specJson())
                .actionJson(existing.actionJson())
                .overlapPolicy(existing.overlapPolicy())
                .catchUpWindowMs(existing.catchUpWindowMs())
                .jitterMs(existing.jitterMs())
                .paused(paused)
                .nextFireTime(nextFire)
                .lastFireTime(lastFire)
                .version(existing.version())
                .createdAt(existing.createdAt())
                .updatedAt(now)
                .build();
    }

    private static void checkVersion(Schedule existing, Long expectedVersion) {
        if (expectedVersion != null && expectedVersion != existing.version()) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION,
                    "Schedule version mismatch: expected "
                            + expectedVersion
                            + " but was "
                            + existing.version());
        }
    }

    private static void validateScheduleId(String scheduleId) {
        if (scheduleId == null || !SCHEDULE_ID_PATTERN.matcher(scheduleId).matches()) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT,
                    "scheduleId must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}");
        }
    }

    private Namespace requireNamespace(String name) {
        Namespace namespace = metadataStore.getNamespaceByName(name);
        if (namespace == null) {
            throw new HistoryException(Code.NOT_FOUND, "Namespace not found: " + name);
        }
        if (namespace.status() == Namespace.NamespaceStatus.DELETING) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION, "Namespace is being deleted: " + name);
        }
        return namespace;
    }

    private Schedule requireSchedule(UUID namespaceId, String scheduleId) {
        Schedule schedule = metadataStore.getSchedule(namespaceId, scheduleId);
        if (schedule == null) {
            throw new HistoryException(Code.NOT_FOUND, "Schedule not found: " + scheduleId);
        }
        return schedule;
    }

    private Normalized normalize(
            Namespace namespace,
            String scheduleId,
            Map<String, Object> spec,
            Map<String, Object> action,
            String overlapPolicy,
            long catchUpWindowMs,
            long jitterMs) {
        ScheduleSpec parsedSpec;
        try {
            parsedSpec = ScheduleSpec.fromMap(spec);
        } catch (IllegalArgumentException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, e.getMessage());
        }
        if (catchUpWindowMs < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "catchUpWindowMs must not be negative");
        }
        if (jitterMs < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "jitterMs must not be negative");
        }
        String policy =
                overlapPolicy == null || overlapPolicy.isBlank()
                        ? "SKIP"
                        : overlapPolicy.trim().toUpperCase();
        if (!List.of("SKIP", "BUFFER_ONE", "CANCEL_OTHER", "TERMINATE_OTHER")
                .contains(policy)) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Unknown overlapPolicy: " + overlapPolicy);
        }
        if (action == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Schedule action is required");
        }
        Map<String, Object> actionMap = new LinkedHashMap<>(action);
        String workflowType = string(actionMap.get("workflowType"));
        String taskQueue = string(actionMap.get("taskQueue"));
        if (workflowType == null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "action.workflowType is required");
        }
        if (taskQueue == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "action.taskQueue is required");
        }
        String targetNamespace = string(actionMap.get("namespace"));
        if (targetNamespace == null) {
            targetNamespace = namespace.name();
        }
        if (SystemNamespaces.SYSTEM_NAMESPACE.equals(targetNamespace)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED,
                    "Schedules cannot target the fuseflow-system namespace");
        }
        Namespace target = metadataStore.getNamespaceByName(targetNamespace);
        if (target == null) {
            throw new HistoryException(
                    Code.NOT_FOUND, "Target namespace not found: " + targetNamespace);
        }
        if (target.status() != Namespace.NamespaceStatus.REGISTERED) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION,
                    "Target namespace is not accepting starts: " + targetNamespace);
        }
        actionMap.put("namespace", targetNamespace);
        String workflowId = string(actionMap.get("workflowId"));
        if (workflowId == null) {
            workflowId = "{scheduleId}-{fireTimeEpochMs}";
            actionMap.put("workflowId", workflowId);
        }
        Map<String, Object> specMap = new LinkedHashMap<>(spec);
        return new Normalized(
                parsedSpec,
                specMap,
                actionMap,
                policy,
                catchUpWindowMs,
                jitterMs);
    }

    private static String string(Object value) {
        if (value == null) {
            return null;
        }
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }

    private record Normalized(
            ScheduleSpec spec,
            Map<String, Object> specMap,
            Map<String, Object> actionMap,
            String overlapPolicy,
            long catchUpWindowMs,
            long jitterMs) {
    }

    public record ScheduleView(Schedule schedule, List<ScheduleRun> recentRuns) {
    }

    public record TriggerResult(String workflowId, UUID runId, String outcome) {
    }

    public record BackfillResult(int scheduled, int started, int skipped) {
    }
    private static Instant parseInstant(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(value.trim());
        } catch (RuntimeException e) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Invalid timestamp: " + value);
        }
    }

}
