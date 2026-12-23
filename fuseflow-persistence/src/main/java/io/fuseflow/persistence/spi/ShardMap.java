package io.fuseflow.persistence.spi;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

/**
 * Cluster shard mapping. {@code shard_id = hash(namespace_id || "/" || workflow_id) & (shard_count
 * - 1)} and {@code shard_group = shard_id / shards_per_group}.
 */
public final class ShardMap {

    public static final int DEFAULT_SHARD_COUNT = 4096;
    public static final int DEFAULT_SHARDS_PER_GROUP = 256;

    private final int shardCount;
    private final int shardsPerGroup;

    public ShardMap() {
        this(DEFAULT_SHARD_COUNT, DEFAULT_SHARDS_PER_GROUP);
    }

    public ShardMap(int shardCount, int shardsPerGroup) {
        if (shardCount < 256 || shardCount > 16_384 || (shardCount & (shardCount - 1)) != 0) {
            throw new IllegalArgumentException(
                    "shard_count must be a power of two in range 256..16384: " + shardCount);
        }
        if (shardsPerGroup < 1) {
            throw new IllegalArgumentException("shards_per_group must be positive: " + shardsPerGroup);
        }
        this.shardCount = shardCount;
        this.shardsPerGroup = shardsPerGroup;
    }

    public int shardCount() {
        return shardCount;
    }

    public int shardsPerGroup() {
        return shardsPerGroup;
    }

    public int shardIdFor(UUID namespaceId, String workflowId) {
        String key = namespaceId + "/" + workflowId;
        return hash(key) & (shardCount - 1);
    }

    public int shardGroupFor(int shardId) {
        checkShardId(shardId);
        return shardId / shardsPerGroup;
    }

    public int shardGroupCount() {
        return (shardCount + shardsPerGroup - 1) / shardsPerGroup;
    }

    /**
     * Inclusive first shard id of a group.
     */
    public int firstShardIdOfGroup(int group) {
        return group * shardsPerGroup;
    }

    /**
     * Exclusive end shard id of a group, capped by the shard count.
     */
    public int endShardIdOfGroup(int group) {
        return Math.min(shardCount, (group + 1) * shardsPerGroup);
    }

    private void checkShardId(int shardId) {
        if (shardId < 0 || shardId >= shardCount) {
            throw new IllegalArgumentException("shard_id out of range: " + shardId);
        }
    }

    private static int hash(String value) {
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return ((digest[0] & 0xFF) << 24)
                    | ((digest[1] & 0xFF) << 16)
                    | ((digest[2] & 0xFF) << 8)
                    | (digest[3] & 0xFF);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
