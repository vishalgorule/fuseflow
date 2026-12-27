package io.fuseflow.sdk.schedule;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.BitSet;
import java.util.Locale;

/**
 * Five-field cron expression (minute hour day-of-month month day-of-week). Supports {@code *},
 * lists, ranges, steps, and month/day names.
 */
public final class CronExpression {

    private static final String[] MONTH_NAMES = {
        "JAN", "FEB", "MAR", "APR", "MAY", "JUN",
        "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"
    };
    private static final String[] DAY_NAMES = {
        "SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"
    };
    private static final int MAX_YEARS = 8;

    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet daysOfMonth;
    private final BitSet months;
    private final BitSet daysOfWeek;
    private final boolean dayOfMonthAny;
    private final boolean dayOfWeekAny;

    private CronExpression(
            BitSet minutes,
            BitSet hours,
            BitSet daysOfMonth,
            BitSet months,
            BitSet daysOfWeek,
            boolean dayOfMonthAny,
            boolean dayOfWeekAny) {
        this.minutes = minutes;
        this.hours = hours;
        this.daysOfMonth = daysOfMonth;
        this.months = months;
        this.daysOfWeek = daysOfWeek;
        this.dayOfMonthAny = dayOfMonthAny;
        this.dayOfWeekAny = dayOfWeekAny;
    }

    public static CronExpression parse(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("Cron expression is required");
        }
        String[] fields = expression.trim().split("\\s+");
        if (fields.length != 5) {
            throw new IllegalArgumentException(
                    "Cron expression must have 5 fields: minute hour day-of-month month day-of-week");
        }
        BitSet minutes = parseField(fields[0], 0, 59, null);
        BitSet hours = parseField(fields[1], 0, 23, null);
        BitSet dom = parseField(fields[2], 1, 31, null);
        BitSet months = parseField(fields[3], 1, 12, monthNames());
        BitSet dow = parseField(fields[4], 0, 7, dayNames());
        if (dow.get(7)) {
            dow.set(0);
        }
        return new CronExpression(
                minutes,
                hours,
                dom,
                months,
                dow,
                fields[2].startsWith("*"),
                fields[4].startsWith("*"));
    }

    public Instant next(Instant after, ZoneId zone) {
        ZonedDateTime cursor =
                after.atZone(zone).truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
        int limitDays = MAX_YEARS * 366;
        for (int i = 0; i < limitDays; i++) {
            if (matchesDay(cursor)) {
                int hour = cursor.getHour();
                int minute = cursor.getMinute();
                int startHour = hour;
                int startMinute = minute;
                for (int h = startHour; h < 24; h++) {
                    if (!hours.get(h)) {
                        continue;
                    }
                    int mStart = (h == startHour) ? startMinute : 0;
                    int nextMinute = minutes.nextSetBit(mStart);
                    if (nextMinute >= 0 && nextMinute < 60) {
                        ZonedDateTime candidate =
                                cursor.withHour(h).withMinute(nextMinute).withSecond(0).withNano(0);
                        if (candidate.toInstant().isAfter(after)) {
                            return candidate.toInstant();
                        }
                    }
                }
            }
            cursor = cursor.plusDays(1).withHour(0).withMinute(0).withSecond(0).withNano(0);
        }
        throw new IllegalArgumentException("Cron expression has no fire time within 8 years");
    }

    private boolean matchesDay(ZonedDateTime time) {
        if (!months.get(time.getMonthValue())) {
            return false;
        }
        boolean domMatch = daysOfMonth.get(time.getDayOfMonth());
        int dow = dayOfWeekNumber(time.getDayOfWeek());
        boolean dowMatch = daysOfWeek.get(dow);
        if (dayOfMonthAny && dayOfWeekAny) {
            return true;
        }
        if (dayOfMonthAny) {
            return dowMatch;
        }
        if (dayOfWeekAny) {
            return domMatch;
        }
        return domMatch || dowMatch;
    }

    private static int dayOfWeekNumber(DayOfWeek dayOfWeek) {
        return dayOfWeek == DayOfWeek.SUNDAY ? 0 : dayOfWeek.getValue();
    }

    private static BitSet parseField(String field, int min, int max, String[] names) {
        BitSet bits = new BitSet(max + 1);
        for (String part : field.split(",")) {
            String item = part.trim();
            if (item.isEmpty()) {
                throw new IllegalArgumentException("Empty cron field item");
            }
            int step = 1;
            String rangePart = item;
            int slash = item.indexOf('/');
            if (slash >= 0) {
                rangePart = item.substring(0, slash);
                String stepText = item.substring(slash + 1);
                try {
                    step = Integer.parseInt(stepText);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid cron step: " + item);
                }
                if (step <= 0) {
                    throw new IllegalArgumentException("Cron step must be positive: " + item);
                }
            }
            int start;
            int end;
            if (rangePart.equals("*")) {
                start = min;
                end = max;
            } else {
                int dash = rangePart.indexOf('-');
                if (dash > 0) {
                    start = parseValue(rangePart.substring(0, dash), names, min, max);
                    end = parseValue(rangePart.substring(dash + 1), names, min, max);
                    if (end < start) {
                        throw new IllegalArgumentException("Cron range end before start: " + item);
                    }
                } else {
                    start = parseValue(rangePart, names, min, max);
                    end = slash >= 0 ? max : start;
                }
            }
            for (int value = start; value <= end; value += step) {
                bits.set(value);
            }
        }
        if (bits.isEmpty()) {
            throw new IllegalArgumentException("Cron field has no values: " + field);
        }
        return bits;
    }

    private static int parseValue(String text, String[] names, int min, int max) {
        String value = text.trim().toUpperCase(Locale.ROOT);
        if (names != null) {
            for (int i = 0; i < names.length; i++) {
                if (names[i].equals(value)) {
                    int numeric = names == monthNames() ? i + 1 : i;
                    checkRange(text, numeric, min, max);
                    return numeric;
                }
            }
        }
        try {
            int numeric = Integer.parseInt(value);
            checkRange(text, numeric, min, max);
            return numeric;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid cron value: " + text);
        }
    }

    private static void checkRange(String text, int value, int min, int max) {
        if (value < min || value > max) {
            throw new IllegalArgumentException(
                    "Cron value out of range [" + min + ".." + max + "]: " + text);
        }
    }

    private static String[] monthNames() {
        return MONTH_NAMES;
    }

    private static String[] dayNames() {
        return DAY_NAMES;
    }
}
