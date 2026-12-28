package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.ExecutionStore;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Raw execution store per shard group plus the placement-routed facade. The raw stores are used
 * by the shard move worker to copy data between groups.
 */
public final class ExecutionGroups implements AutoCloseable {

    private final Map<String, ExecutionStore> stores;
    private final List<AutoCloseable> closeables;

    public ExecutionGroups(Map<String, ExecutionStore> stores) {
        this(stores, List.of());
    }

    public ExecutionGroups(Map<String, ExecutionStore> stores, List<AutoCloseable> closeables) {
        if (stores == null || stores.isEmpty()) {
            throw new IllegalArgumentException("At least one execution group store is required");
        }
        this.stores = Map.copyOf(stores);
        this.closeables =
                closeables == null ? List.of() : List.copyOf(new ArrayList<>(closeables));
    }

    public Map<String, ExecutionStore> stores() {
        return stores;
    }

    public RoutingExecutionStore routing(PlacementCache placements) {
        return new RoutingExecutionStore(placements, stores);
    }

    @Override
    public void close() {
        for (AutoCloseable closeable : closeables) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // Best effort close for extra execution group connection pools.
            }
        }
    }
}
