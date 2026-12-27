package io.fuseflow.history.engine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Background loop for one history node: renews owned shard leases and processes shard tasks.
 */
public final class HistoryRuntime implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HistoryRuntime.class);

    private final HistoryEngine engine;
    private final Duration tickInterval;
    private final Duration renewInterval;
    private final ScheduledExecutorService executor;
    private volatile long lastRenewNanos;

    public HistoryRuntime(HistoryEngine engine, Duration tickInterval, Duration renewInterval) {
        this.engine = engine;
        this.tickInterval = tickInterval;
        this.renewInterval = renewInterval;
        this.executor =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "history-runtime-" + engine.nodeId());
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    public HistoryRuntime(HistoryEngine engine) {
        this(engine, Duration.ofMillis(100), Duration.ofSeconds(5));
    }

    public void start() {
        lastRenewNanos = System.nanoTime();
        long millis = Math.max(10, tickInterval.toMillis());
        executor.scheduleWithFixedDelay(this::tickSafe, millis, millis, TimeUnit.MILLISECONDS);
    }

    private void tickSafe() {
        try {
            tick();
        } catch (RuntimeException e) {
            log.warn("History runtime tick failed", e);
        }
    }

    void tick() {
        long now = System.nanoTime();
        if (now - lastRenewNanos >= renewInterval.toNanos()) {
            lastRenewNanos = now;
            engine.heartbeatNode();
            engine.renewOwnedShards();
        }
        engine.processShardTasksOnce();
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
