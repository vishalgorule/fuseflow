package io.fuseflow.persistence.spi;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

/**
 * Workflow-to-shard mapping. {@code shard_id = hash(namespace_id || "/" || workflow_id) & (shard_count
 * - 1)}. {@code shard_count} is fixed at cluster creation. Shard-to-group mapping comes from
 * {@code shard_placement} in the metadata database and is planned with {@link ShardRing}.
 */
public final class ShardMap {

    public static final int DEFAULT_SHARD_COUNT = 4096;

    private final int shardCount;

    public ShardMap() {
        this(DEFAULT_SHARD_COUNT);
    }

    public ShardMap(int shardCount) {
        if (shardCount < 256 || shardCount > 16_384 || (shardCount & (shardCount - 1)) != 0) {
            throw new IllegalArgumentException(
                    "shard_count must be a power of two in range 256..16384: " + shardCount);
        }
        this.shardCount = shardCount;
    }

    public int shardCount() {
        return shardCount;
    }

    public int shardIdFor(UUID namespaceId, String workflowId) {
        String key = namespaceId + "/" + workflowId;
        return hash(key) & (shardCount - 1);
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
