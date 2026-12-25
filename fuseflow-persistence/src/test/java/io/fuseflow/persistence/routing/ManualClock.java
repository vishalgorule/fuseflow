package io.fuseflow.persistence.routing;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * Clock for tests that advance time by hand.
 */
final class ManualClock extends Clock {

    private Instant instant;

    ManualClock(Instant instant) {
        this.instant = instant;
    }

    void advance(java.time.Duration duration) {
        instant = instant.plus(duration);
    }

    @Override
    public ZoneId getZone() {
        return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
        return this;
    }

    @Override
    public Instant instant() {
        return instant;
    }
}
