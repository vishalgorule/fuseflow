package io.fuseflow.matching.engine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Background loop for one matching node: renews partition leases, expires dispatch leases, checks
 * no-poller alerts, and expires idle sticky queues.
 */
public final class MatchingRuntime implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MatchingRuntime.class);

    private final MatchingEngine engine;
    private final Clock clock;
    private final Duration tickInterval;
    private final Duration renewInterval;
    private final Duration claimInterval;
    private final ScheduledExecutorService executor;
    private volatile Instant lastRenew;
    private volatile Instant lastClaim;
    private volatile boolean started;

    public MatchingRuntime(MatchingEngine engine, Duration tickInterval, Duration renewInterval) {
        this(engine, tickInterval, renewInterval, Duration.ZERO);
    }

    public MatchingRuntime(
            MatchingEngine engine,
            Duration tickInterval,
            Duration renewInterval,
            Duration claimInterval) {
        this.engine = engine;
        this.clock = engine.clock();
        this.tickInterval = tickInterval == null ? Duration.ofSeconds(1) : tickInterval;
        this.renewInterval = renewInterval == null ? Duration.ofSeconds(5) : renewInterval;
        this.claimInterval = claimInterval == null ? Duration.ZERO : claimInterval;
        this.lastRenew = this.clock.instant();
        this.lastClaim = this.clock.instant();
        this.executor =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "matching-runtime-" + engine.nodeId());
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    public void start() {
        engine.heartbeatNode();
        engine.monitor().discoverAll();
        started = true;
        long millis = Math.max(10, tickInterval.toMillis());
        executor.scheduleWithFixedDelay(this::tickSafe, millis, millis, TimeUnit.MILLISECONDS);
    }

    public boolean isStarted() {
        return started;
    }

    private void tickSafe() {
        try {
            tick();
        } catch (RuntimeException e) {
            log.warn("Matching runtime tick failed", e);
        }
    }

    void tick() {
        Instant now = clock.instant();
        if (!now.isBefore(lastRenew.plus(renewInterval))) {
            engine.heartbeatNode();
            engine.renewOwned();
            lastRenew = now;
        }
        if (!claimInterval.isZero()
                && !claimInterval.isNegative()
                && !now.isBefore(lastClaim.plus(claimInterval))) {
            engine.claimExpiredPartitions(4);
            lastClaim = now;
        }
        engine.tick(now);
    }

    public MatchingEngine engine() {
        return engine;
    }

    public java.util.List<String> activeAlerts() {
        return engine.monitor().activeAlerts();
    }

    public java.util.Map<String, Long> metrics() {
        return engine.metrics().snapshot();
    }

    @Override
    public void close() {
        started = false;
        executor.shutdownNow();
        engine.ownership().releaseAll();
    }
}
