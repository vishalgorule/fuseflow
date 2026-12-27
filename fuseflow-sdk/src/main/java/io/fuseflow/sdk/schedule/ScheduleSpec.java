package io.fuseflow.sdk.schedule;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;

/**
 * Schedule timing spec: either a cron expression or a fixed interval, with an optional timezone
 * and start/end bounds.
 */
public record ScheduleSpec(
        String cron,
        Long intervalSeconds,
        String timezone,
        Instant startTime,
        Instant endTime) {

    public ScheduleSpec {
        boolean hasCron = cron != null && !cron.isBlank();
        boolean hasInterval = intervalSeconds != null;
        if (hasCron == hasInterval) {
            throw new IllegalArgumentException(
                    "Schedule spec must set exactly one of cron or intervalSeconds");
        }
        if (hasCron) {
            CronExpression.parse(cron);
        }
        if (hasInterval && intervalSeconds <= 0) {
            throw new IllegalArgumentException("intervalSeconds must be positive");
        }
        if (endTime != null && startTime != null && endTime.isBefore(startTime)) {
            throw new IllegalArgumentException("endTime must not be before startTime");
        }
        validateZone(timezone);
    }

    public static ScheduleSpec fromMap(Map<String, Object> map) {
        if (map == null) {
            throw new IllegalArgumentException("Schedule spec is required");
        }
        String cron = stringValue(map.get("cron"));
        Long interval = longValue(map.get("intervalSeconds"));
        if (interval == null) {
            interval = longValue(map.get("intervalSeconds"));
        }
        String timezone = stringValue(map.get("timezone"));
        Instant start = instantValue(map.get("startTime"));
        Instant end = instantValue(map.get("endTime"));
        return new ScheduleSpec(cron, interval, timezone, start, end);
    }

    public ZoneId zone() {
        return validateZone(timezone);
    }

    private static ZoneId validateZone(String timezone) {
        if (timezone == null || timezone.isBlank()) {
            return ZoneOffset.UTC;
        }
        try {
            ZoneId zone = ZoneId.of(timezone.trim());
            zone.getRules();
            return zone;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid timezone: " + timezone);
        }
    }

    /**
     * Returns the first fire time strictly after {@code after}, or null when the schedule ended.
     */
    public Instant nextFireAfter(Instant after) {
        Instant base = after == null ? Instant.EPOCH : after;
        Instant candidate;
        if (cron != null && !cron.isBlank()) {
            ZoneId zone = zone();
            Instant search = base;
            if (startTime != null && search.isBefore(startTime)) {
                search = startTime.minusMillis(1);
            }
            candidate = CronExpression.parse(cron).next(search, zone);
        } else {
            long stepMs = intervalSeconds * 1000L;
            if (startTime != null && base.isBefore(startTime)) {
                candidate = startTime;
            } else if (startTime != null) {
                long elapsed = Math.max(0, Duration.between(startTime, base).toMillis());
                long steps = elapsed / stepMs + 1;
                candidate = startTime.plusMillis(steps * stepMs);
            } else {
                candidate = base.plusMillis(stepMs);
            }
        }
        if (startTime != null && candidate.isBefore(startTime)) {
            candidate = startTime;
        }
        if (endTime != null && candidate.isAfter(endTime)) {
            return null;
        }
        return candidate;
    }

    static String stringValue(Object value) {
        if (value == null) {
            return null;
        }
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }

    static Long longValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid number: " + value);
        }
    }

    static Instant instantValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Instant instant) {
            return instant;
        }
        String text = String.valueOf(value).trim();
        if (text.isEmpty()) {
            return null;
        }
        try {
            return Instant.parse(text);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid timestamp: " + text);
        }
    }

    public static Instant now(Clock clock) {
        return clock.instant();
    }
}
