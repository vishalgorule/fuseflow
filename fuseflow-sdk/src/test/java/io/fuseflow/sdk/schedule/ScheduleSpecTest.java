package io.fuseflow.sdk.schedule;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.ZoneId;
import java.util.Map;

class ScheduleSpecTest {

    @Test
    void cronFiresInRequestedTimezoneAndRespectsBounds() {
        ScheduleSpec spec =
                ScheduleSpec.fromMap(
                        Map.of(
                                "cron", "0 6 * * *",
                                "timezone", "Asia/Kolkata",
                                "startTime", "2026-01-01T00:00:00Z",
                                "endTime", "2026-01-03T00:00:00Z"));
        Instant first = spec.nextFireAfter(Instant.parse("2026-01-01T00:00:00Z"));
        // 06:00 Asia/Kolkata is 00:30 UTC.
        assertEquals(Instant.parse("2026-01-01T00:30:00Z"), first);
        Instant second = spec.nextFireAfter(first);
        assertEquals(Instant.parse("2026-01-02T00:30:00Z"), second);
        assertNull(spec.nextFireAfter(second));
        assertEquals(ZoneId.of("Asia/Kolkata"), spec.zone());
    }

    @Test
    void cronSupportsListsRangesStepsAndNames() {
        CronExpression expression = CronExpression.parse("*/15 9-10 * JAN,MAR MON-FRI");
        Instant next = expression.next(Instant.parse("2026-01-05T09:00:00Z"), ZoneId.of("UTC"));
        assertEquals(Instant.parse("2026-01-05T09:15:00Z"), next);
        Instant afterLast = expression.next(Instant.parse("2026-01-05T10:45:00Z"), ZoneId.of("UTC"));
        assertEquals(Instant.parse("2026-01-06T09:00:00Z"), afterLast);
    }

    @Test
    void intervalAlignsToStartTimeAndRejectsInvalidSpecs() {
        ScheduleSpec spec =
                ScheduleSpec.fromMap(
                        Map.of(
                                "intervalSeconds", 10,
                                "startTime", "2026-01-01T00:00:00Z"));
        assertEquals(
                Instant.parse("2026-01-01T00:00:10Z"),
                spec.nextFireAfter(Instant.parse("2026-01-01T00:00:00Z")));
        assertEquals(
                Instant.parse("2026-01-01T00:00:30Z"),
                spec.nextFireAfter(Instant.parse("2026-01-01T00:00:25Z")));
        assertThrows(
                IllegalArgumentException.class,
                () -> ScheduleSpec.fromMap(Map.of("cron", "0 6 * * *", "intervalSeconds", 60)));
        assertThrows(
                IllegalArgumentException.class,
                () -> ScheduleSpec.fromMap(Map.of("cron", "bad cron")));
        assertThrows(
                IllegalArgumentException.class,
                () -> ScheduleSpec.fromMap(Map.of("intervalSeconds", 10, "timezone", "Mars/Olympus")));
    }
}
