package io.fuseflow.persistence.routing;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Starting cluster sizes from the deployment guide. A preset seeds the shard count and the number
 * of initial execution shard groups. Shard count stays fixed after creation; groups can be added
 * later with a ring change.
 */
public enum ClusterPreset {
    SMALL(256, 1),
    MEDIUM(1024, 4),
    LARGE(4096, 16),
    X_LARGE(16384, 64);

    private final int shardCount;
    private final int initialGroups;

    ClusterPreset(int shardCount, int initialGroups) {
        this.shardCount = shardCount;
        this.initialGroups = initialGroups;
    }

    public int shardCount() {
        return shardCount;
    }

    public int initialGroups() {
        return initialGroups;
    }

    public List<String> defaultGroupIds() {
        List<String> ids = new ArrayList<>(initialGroups);
        for (int i = 1; i <= initialGroups; i++) {
            ids.add("exec-" + i);
        }
        return List.copyOf(ids);
    }

    public static ClusterPreset parse(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String normalized = value.trim().toUpperCase(Locale.ROOT).replace('-', '_');
        try {
            return ClusterPreset.valueOf(normalized);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown cluster preset: " + value);
        }
    }
}
