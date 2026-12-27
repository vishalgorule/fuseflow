package io.fuseflow.internalworker.schedule;

import io.fuseflow.internalworker.runtime.InternalWorkerClient;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Applies schedule state syncs through the API internal RPC and exposes the clock through an
 * activity result so the workflow stays replay deterministic.
 */
public final class ScheduleStateActivityImpl implements ScheduleStateActivity {

    private final InternalWorkerClient client;
    private final Clock clock;

    public ScheduleStateActivityImpl(InternalWorkerClient client, Clock clock) {
        this.client = client;
        this.clock = clock;
    }

    @Override
    public Map<String, Object> sync(Map<String, Object> input) {
        Map<String, Object> safe = input == null ? Map.of() : input;
        String namespaceId = string(safe.get("scheduleNamespaceId"));
        String scheduleId = string(safe.get("scheduleId"));
        long nowEpochMs = clock.millis();
        if (namespaceId != null && scheduleId != null) {
            boolean paused = Boolean.TRUE.equals(safe.get("paused"));
            Instant lastFire = instant(safe.get("lastFireTimeMs"));
            Instant nextFire = instant(safe.get("nextFireTimeMs"));
            try {
                nowEpochMs =
                        client.syncScheduleState(
                                UUID.fromString(namespaceId),
                                scheduleId,
                                paused,
                                lastFire,
                                nextFire);
            } catch (RuntimeException ignored) {
                // Schedule may have been deleted while the workflow is winding down.
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("nowEpochMs", nowEpochMs);
        return result;
    }

    private static String string(Object value) {
        if (value == null) {
            return null;
        }
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }

    private static Instant instant(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return Instant.ofEpochMilli(number.longValue());
        }
        String text = String.valueOf(value).trim();
        if (text.isEmpty()) {
            return null;
        }
        try {
            return Instant.ofEpochMilli(Long.parseLong(text));
        } catch (NumberFormatException e) {
            return Instant.parse(text);
        }
    }
}
