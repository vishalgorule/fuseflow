package io.fuseflow.history.engine;

import io.fuseflow.persistence.routing.ShardMoveWorker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Background loop for one history node: renews owned shard leases, claims expired shards, advances
 * shard moves, and processes shard tasks.
 */
public final class HistoryRuntime implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HistoryRuntime.class);
    private static final int DEFAULT_CLAIM_BATCH = 4;

    private final HistoryEngine engine;
    private final Duration tickInterval;
    private final Duration renewInterval;
    private final Duration claimInterval;
    private final Duration moveInterval;
    private final ShardMoveWorker moveWorker;
    private final ScheduledExecutorService executor;
    private volatile long lastRenewNanos;
    private volatile long lastClaimNanos;
    private volatile long lastMoveNanos;
    private volatile boolean started;

    public HistoryRuntime(HistoryEngine engine, Duration tickInterval, Duration renewInterval) {
        this(
                engine,
                tickInterval,
                renewInterval,
                Duration.ZERO,
                Duration.ZERO,
                null);
    }

    public HistoryRuntime(
            HistoryEngine engine,
            Duration tickInterval,
            Duration renewInterval,
            Duration claimInterval,
            Duration moveInterval,
            ShardMoveWorker moveWorker) {
        this.engine = engine;
        this.tickInterval = tickInterval;
        this.renewInterval = renewInterval;
        this.claimInterval = claimInterval == null ? Duration.ZERO : claimInterval;
        this.moveInterval = moveInterval == null ? Duration.ZERO : moveInterval;
        this.moveWorker = moveWorker;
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
        engine.heartbeatNode();
        lastRenewNanos = System.nanoTime();
        lastClaimNanos = lastRenewNanos;
        lastMoveNanos = lastRenewNanos;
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
        if (!claimInterval.isZero() && !claimInterval.isNegative()
                && now - lastClaimNanos >= claimInterval.toNanos()) {
            lastClaimNanos = now;
            engine.claimUnownedShardsOnce(DEFAULT_CLAIM_BATCH);
        }
        if (moveWorker != null
                && !moveInterval.isZero()
                && !moveInterval.isNegative()
                && now - lastMoveNanos >= moveInterval.toNanos()) {
            lastMoveNanos = now;
            moveWorker.processPending();
        }
        engine.processShardTasksOnce();
    }

    @Override
    public void close() {
        started = false;
        executor.shutdownNow();
        engine.releaseOwnedShards();
    }
}
