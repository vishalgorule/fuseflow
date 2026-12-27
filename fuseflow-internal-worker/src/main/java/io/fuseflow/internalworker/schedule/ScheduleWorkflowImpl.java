package io.fuseflow.internalworker.schedule;

import io.fuseflow.sdk.schedule.ScheduleSpec;
import io.fuseflow.sdk.workflow.WorkflowContext;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Schedule loop: durable timer per next fire, overlap policy via the fire activity, pause/update/
 * trigger/backfill through the {@code command} signal, and deterministic catch-up inside the
 * configured window.
 */
public final class ScheduleWorkflowImpl implements ScheduleWorkflow {

    private static final Duration IDLE_WAIT = Duration.ofDays(365);
    private static final Duration BUFFER_RETRY = Duration.ofMillis(200);

    private String scheduleId;
    private String scheduleNamespaceId;
    private String scheduleNamespace;
    private ScheduleSpec spec;
    private Map<String, Object> action = Map.of();
    private String overlapPolicy = "SKIP";
    private long catchUpWindowMs;
    private long jitterMs;
    private boolean paused;
    private Long lastFireTimeMs;
    private Instant nextFire;
    private long now;
    private String previousWorkflowId;
    private String previousRunId;
    private String previousNamespace;
    private Map<String, Object> pendingFire;
    private boolean pendingIsTrigger;

    @Override
    public void run(Map<String, Object> input) {
        WorkflowContext context = WorkflowContext.current();
        applyScheduleInput(input);
        now = syncState(context, null);
        if (paused) {
            nextFire = null;
        } else {
            nextFire = nextAfterInitial(now);
        }
        now = syncState(context, null);
        while (true) {
            Object rawCommand;
            Duration wait = nextWait();
            rawCommand = context.awaitSignal("command", wait);
            if (rawCommand instanceof Map<?, ?> rawMap) {
                Map<String, Object> command = asMap(rawMap);
                String type = string(command.get("type"));
                if ("delete".equals(type)) {
                    return;
                }
                if ("trigger".equals(type)) {
                    handleTrigger(context, command);
                    continue;
                }
                if ("backfill".equals(type)) {
                    handleBackfill(context, command);
                    continue;
                }
                handleScheduleChange(context, command, type == null ? "refresh" : type);
                continue;
            }
            now = syncState(context, null);
            if (paused) {
                nextFire = null;
                pendingFire = null;
                pendingIsTrigger = false;
                continue;
            }
            if (pendingFire != null) {
                resolvePending(context);
                continue;
            }
            if (nextFire == null) {
                continue;
            }
            long fireAt = nextFire.toEpochMilli();
            long due = fireAt + jitterFor(fireAt);
            if (now < due) {
                continue;
            }
            fireScheduled(context, nextFire);
        }
    }

    private Duration nextWait() {
        if (pendingFire != null) {
            return BUFFER_RETRY;
        }
        if (paused || nextFire == null) {
            return IDLE_WAIT;
        }
        long fireAt = nextFire.toEpochMilli() + jitterFor(nextFire.toEpochMilli());
        long delayMs = Math.max(1L, fireAt - now);
        long maxMs = IDLE_WAIT.toMillis();
        return Duration.ofMillis(Math.min(delayMs, maxMs));
    }

    private void handleScheduleChange(
            WorkflowContext context, Map<String, Object> command, String type) {
        if (command.get("schedule") instanceof Map<?, ?> scheduleMap) {
            applyScheduleInput(asMap(scheduleMap));
        }
        pendingFire = null;
        pendingIsTrigger = false;
        now = syncState(context, null);
        if (paused) {
            nextFire = null;
        } else {
            boolean catchUp = "unpause".equals(type);
            Instant base = catchUp && lastFireTimeMs != null
                    ? Instant.ofEpochMilli(lastFireTimeMs)
                    : Instant.ofEpochMilli(now);
            Instant candidate = spec.nextFireAfter(base);
            nextFire = skipMissed(candidate, now);
        }
        now = syncState(context, null);
    }

    private Instant nextAfterInitial(long nowMs) {
        if (lastFireTimeMs != null) {
            Instant candidate = spec.nextFireAfter(Instant.ofEpochMilli(lastFireTimeMs));
            return skipMissed(candidate, nowMs);
        }
        return skipMissed(spec.nextFireAfter(Instant.ofEpochMilli(nowMs)), nowMs);
    }

    private Instant skipMissed(Instant candidate, long nowMs) {
        Instant current = candidate;
        long threshold = nowMs - catchUpWindowMs;
        while (current != null && current.toEpochMilli() < threshold) {
            Instant next = spec.nextFireAfter(current);
            if (next == null || !next.isAfter(current)) {
                return null;
            }
            current = next;
        }
        return current;
    }

    private void fireScheduled(WorkflowContext context, Instant fireTime) {
        long fireMs = fireTime.toEpochMilli();
        Map<String, Object> request = fireRequest(fireMs, "fire:" + fireMs);
        Map<String, Object> result = fire(context, request);
        String outcome = string(result.get("outcome"));
        now = Math.max(now, longValue(result.get("nowEpochMs"), now));
        if ("BUFFERED".equals(outcome)) {
            pendingFire = request;
            pendingIsTrigger = false;
            return;
        }
        if ("STARTED".equals(outcome)) {
            rememberPrevious(result);
        }
        lastFireTimeMs = fireMs;
        nextFire = spec.nextFireAfter(Instant.ofEpochMilli(fireMs));
        nextFire = skipMissed(nextFire, now);
        now = syncState(context, null);
    }

    private void resolvePending(WorkflowContext context) {
        Map<String, Object> request = pendingFire;
        Map<String, Object> result = fire(context, request);
        String outcome = string(result.get("outcome"));
        now = Math.max(now, longValue(result.get("nowEpochMs"), now));
        if ("BUFFERED".equals(outcome)) {
            return;
        }
        if ("STARTED".equals(outcome)) {
            rememberPrevious(result);
        }
        if (!pendingIsTrigger) {
            long fireMs = longValue(result.get("fireTimeMs"), longValue(request.get("fireTimeMs"), now));
            lastFireTimeMs = fireMs;
            nextFire = spec.nextFireAfter(Instant.ofEpochMilli(fireMs));
            nextFire = skipMissed(nextFire, now);
            now = syncState(context, null);
        }
        pendingFire = null;
        pendingIsTrigger = false;
    }

    private void handleTrigger(WorkflowContext context, Map<String, Object> command) {
        long fireMs = longValue(command.get("fireTimeMs"), now);
        String fireKey = string(command.get("fireKey"));
        if (fireKey == null) {
            String triggerId = string(command.get("triggerId"));
            fireKey = "trigger:" + (triggerId == null ? fireMs : triggerId);
        }
        Map<String, Object> request = fireRequest(fireMs, fireKey);
        Map<String, Object> result = fire(context, request);
        now = Math.max(now, longValue(result.get("nowEpochMs"), now));
        String outcome = string(result.get("outcome"));
        if ("STARTED".equals(outcome)) {
            rememberPrevious(result);
        } else if ("BUFFERED".equals(outcome)) {
            pendingFire = request;
            pendingIsTrigger = true;
        }
    }

    private void handleBackfill(WorkflowContext context, Map<String, Object> command) {
        Object rawTimes = command.get("fireTimesMs");
        if (!(rawTimes instanceof List<?> times)) {
            return;
        }
        for (Object item : times) {
            long fireMs = item instanceof Number number ? number.longValue() : 0L;
            if (fireMs <= 0) {
                continue;
            }
            Map<String, Object> request = fireRequest(fireMs, "fire:" + fireMs);
            Map<String, Object> result = fire(context, request);
            now = Math.max(now, longValue(result.get("nowEpochMs"), now));
            if ("STARTED".equals(string(result.get("outcome")))) {
                rememberPrevious(result);
            }
        }
        now = syncState(context, null);
    }

    private Map<String, Object> fireRequest(long fireTimeMs, String fireKey) {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("scheduleId", scheduleId);
        request.put("scheduleNamespaceId", scheduleNamespaceId);
        request.put("action", action);
        request.put("overlapPolicy", overlapPolicy);
        request.put("fireTimeMs", fireTimeMs);
        request.put("fireKey", fireKey);
        if (previousWorkflowId != null) {
            request.put("previousWorkflowId", previousWorkflowId);
        }
        if (previousRunId != null) {
            request.put("previousRunId", previousRunId);
        }
        if (previousNamespace != null) {
            request.put("previousNamespace", previousNamespace);
        }
        return request;
    }

    private Map<String, Object> fire(WorkflowContext context, Map<String, Object> request) {
        Object result =
                context.executeActivity(ScheduleFireActivity.class, new LinkedHashMap<>(request));
        return asMap(result);
    }

    private void rememberPrevious(Map<String, Object> result) {
        String workflowId = string(result.get("workflowId"));
        if (workflowId == null) {
            return;
        }
        previousWorkflowId = workflowId;
        previousRunId = string(result.get("runId"));
        String namespace = string(result.get("targetNamespace"));
        if (namespace != null) {
            previousNamespace = namespace;
        }
    }

    private long syncState(WorkflowContext context, String reason) {
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("scheduleNamespaceId", scheduleNamespaceId);
        input.put("scheduleId", scheduleId);
        input.put("paused", paused);
        if (lastFireTimeMs != null) {
            input.put("lastFireTimeMs", lastFireTimeMs);
        }
        if (nextFire != null) {
            input.put("nextFireTimeMs", nextFire.toEpochMilli());
        }
        Object result =
                context.executeActivity(ScheduleStateActivity.class, input);
        Map<String, Object> map = asMap(result);
        return longValue(map.get("nowEpochMs"), now);
    }

    private void applyScheduleInput(Map<String, Object> input) {
        if (input == null) {
            return;
        }
        if (input.containsKey("scheduleId")) {
            scheduleId = string(input.get("scheduleId"));
        }
        if (input.containsKey("scheduleNamespaceId")) {
            scheduleNamespaceId = string(input.get("scheduleNamespaceId"));
        }
        if (input.containsKey("scheduleNamespace")) {
            scheduleNamespace = string(input.get("scheduleNamespace"));
        }
        if (input.get("spec") instanceof Map<?, ?> specMap) {
            spec = ScheduleSpec.fromMap(asMap(specMap));
        }
        if (input.get("action") instanceof Map<?, ?> actionMap) {
            action = asMap(actionMap);
        }
        if (input.containsKey("overlapPolicy")) {
            String value = string(input.get("overlapPolicy"));
            if (value != null) {
                overlapPolicy = value;
            }
        }
        if (input.containsKey("catchUpWindowMs")) {
            catchUpWindowMs = Math.max(0, longValue(input.get("catchUpWindowMs"), catchUpWindowMs));
        }
        if (input.containsKey("jitterMs")) {
            jitterMs = Math.max(0, longValue(input.get("jitterMs"), jitterMs));
        }
        if (input.containsKey("paused")) {
            paused = Boolean.TRUE.equals(input.get("paused"));
        }
        if (input.containsKey("lastFireTimeMs")) {
            Object value = input.get("lastFireTimeMs");
            lastFireTimeMs = value == null ? null : longValue(value, 0);
        }
        if (input.containsKey("nextFireTimeMs")) {
            Object value = input.get("nextFireTimeMs");
            nextFire = value == null ? null : Instant.ofEpochMilli(longValue(value, 0));
        }
    }

    private long jitterFor(long fireTimeMs) {
        if (jitterMs <= 0) {
            return 0L;
        }
        int bound = (int) Math.min(jitterMs, Integer.MAX_VALUE - 1);
        return Math.floorMod((scheduleId + ":" + fireTimeMs).hashCode(), bound);
    }

    private static Map<String, Object> asMap(Object value) {
        if (!(value instanceof Map<?, ?> map)) {
            return Map.of();
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            result.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        return result;
    }

    private static String string(Object value) {
        if (value == null) {
            return null;
        }
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }

    private static long longValue(Object value, long fallback) {
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
