package io.fuseflow.persistence.spi;

import io.fuseflow.persistence.spi.model.ShardGroup;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Consistent hash ring over execution shard groups. The ring is a planner only: runtime routing
 * reads {@code shard_placement} in the metadata database, never the ring.
 *
 * <p>Each ACTIVE group gets {@code weight} virtual nodes on a 64-bit circle at
 * {@code SHA-256(group_id + "#" + i)} for {@code i = 0 .. weight - 1}. A shard goes to the first
 * group point clockwise from {@code SHA-256("shard:" + shard_id)}.
 */
public final class ShardRing {

    public static final int DEFAULT_WEIGHT = 256;

    private final TreeMap<Long, String> points;

    public ShardRing(List<ShardGroup> groups) {
        if (groups == null || groups.isEmpty()) {
            throw new IllegalArgumentException("At least one shard group is required");
        }
        List<ShardGroup> active =
                groups.stream()
                        .filter(group -> group.status() == ShardGroup.Status.ACTIVE)
                        .sorted(Comparator.comparing(ShardGroup::groupId))
                        .toList();
        if (active.isEmpty()) {
            throw new IllegalArgumentException("At least one ACTIVE shard group is required");
        }
        TreeMap<Long, String> ring = new TreeMap<>(Long::compareUnsigned);
        for (ShardGroup group : active) {
            if (group.weight() < 1) {
                throw new IllegalArgumentException(
                        "Shard group weight must be positive: " + group.groupId());
            }
            for (int i = 0; i < group.weight(); i++) {
                ring.putIfAbsent(hash64(group.groupId() + "#" + i), group.groupId());
            }
        }
        this.points = ring;
    }

    /**
     * Returns the group that owns the shard on this ring.
     */
    public String groupForShard(int shardId) {
        long point = hash64("shard:" + shardId);
        Map.Entry<Long, String> entry = points.ceilingEntry(point);
        if (entry == null) {
            entry = points.firstEntry();
        }
        return entry.getValue();
    }

    /**
     * Computes the target group for every shard id in {@code 0 .. shardCount - 1}.
     */
    public Map<Integer, String> plan(int shardCount) {
        if (shardCount < 1) {
            throw new IllegalArgumentException("shardCount must be positive: " + shardCount);
        }
        Map<Integer, String> target = new LinkedHashMap<>(shardCount);
        for (int shardId = 0; shardId < shardCount; shardId++) {
            target.put(shardId, groupForShard(shardId));
        }
        return Collections.unmodifiableMap(target);
    }

    private static long hash64(String value) {
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            long result = 0;
            for (int i = 0; i < 8; i++) {
                result = (result << 8) | (digest[i] & 0xFFL);
            }
            return result;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
