package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ShardPlacement;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Caches {@code shard_placement} rows by {@code ring_version}. It reads the cluster ring version on
 * lookup, reloads the placement map when the version changes, and polls at least every refresh
 * interval.
 */
public final class PlacementCache {

    public static final Duration DEFAULT_REFRESH_INTERVAL = Duration.ofSeconds(2);

    private final MetadataStore metadataStore;
    private final Duration refreshInterval;
    private final Clock clock;
    private final Object lock = new Object();
    private volatile Snapshot snapshot;

    public PlacementCache(MetadataStore metadataStore) {
        this(metadataStore, DEFAULT_REFRESH_INTERVAL, Clock.systemUTC());
    }

    public PlacementCache(MetadataStore metadataStore, Duration refreshInterval, Clock clock) {
        if (metadataStore == null) {
            throw new IllegalArgumentException("metadataStore is required");
        }
        if (refreshInterval == null || refreshInterval.isZero() || refreshInterval.isNegative()) {
            throw new IllegalArgumentException("refreshInterval must be positive");
        }
        this.metadataStore = metadataStore;
        this.refreshInterval = refreshInterval;
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    /**
     * Returns the placement for a shard. Loads or refreshes the cache when it is missing, or after
     * the refresh interval has elapsed.
     */
    public ShardPlacement placementFor(int shardId) {
        refreshIfDue();
        Snapshot current = snapshot;
        if (current == null) {
            throw new StoreException.NotFound("Shard placement is not initialized");
        }
        ShardPlacement placement = current.placements().get(shardId);
        if (placement == null) {
            throw new StoreException.NotFound("No shard placement row for shard " + shardId);
        }
        return placement;
    }

    /**
     * Checks the cluster ring version and reloads the placement rows when it changed.
     */
    public void refreshIfVersionChanged() {
        synchronized (lock) {
            refreshLocked(false);
        }
    }

    /**
     * Returns the cached ring version, refreshing first when due.
     */
    public long ringVersion() {
        refreshIfDue();
        Snapshot current = snapshot;
        return current == null ? 0L : current.ringVersion();
    }

    private void refreshIfDue() {
        Snapshot current = snapshot;
        if (current != null
                && clock.millis() - current.loadedAtMillis() < refreshInterval.toMillis()) {
            return;
        }
        synchronized (lock) {
            refreshLocked(true);
        }
    }

    private void refreshLocked(boolean checkInterval) {
        long now = clock.millis();
        Snapshot current = snapshot;
        if (checkInterval
                && current != null
                && now - current.loadedAtMillis() < refreshInterval.toMillis()) {
            return;
        }
        ClusterMetadata metadata = metadataStore.getClusterMetadata();
        if (metadata == null) {
            snapshot = null;
            return;
        }
        if (current != null && current.ringVersion() == metadata.ringVersion()) {
            snapshot = new Snapshot(current.ringVersion(), current.placements(), now);
            return;
        }
        List<ShardPlacement> rows = metadataStore.listShardPlacements();
        Map<Integer, ShardPlacement> placements = new HashMap<>(rows.size() * 2);
        for (ShardPlacement row : rows) {
            placements.put(row.shardId(), row);
        }
        snapshot = new Snapshot(metadata.ringVersion(), Map.copyOf(placements), now);
    }

    private record Snapshot(
            long ringVersion, Map<Integer, ShardPlacement> placements, long loadedAtMillis) {
    }
}
