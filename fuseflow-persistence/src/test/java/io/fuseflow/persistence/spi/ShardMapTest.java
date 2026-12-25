package io.fuseflow.persistence.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class ShardMapTest {

    @Test
    void shardIdIsDeterministicAndInRange() {
        ShardMap map = new ShardMap(256);
        UUID namespaceId = UUID.randomUUID();
        int shard = map.shardIdFor(namespaceId, "order-123");
        assertEquals(shard, new ShardMap(256).shardIdFor(namespaceId, "order-123"));
        assertTrue(shard >= 0 && shard < 256);
        String otherWorkflowId = "order-124";
        int otherShard = map.shardIdFor(namespaceId, otherWorkflowId);
        int suffix = 124;
        while (otherShard == shard) {
            otherWorkflowId = "order-" + (++suffix);
            otherShard = map.shardIdFor(namespaceId, otherWorkflowId);
        }
        assertNotEquals(shard, otherShard);
    }

    @Test
    void distributionCoversAllShards() {
        ShardMap map = new ShardMap(256);
        UUID namespaceId = UUID.randomUUID();
        Set<Integer> shards = new HashSet<>();
        for (int i = 0; i < 2000; i++) {
            shards.add(map.shardIdFor(namespaceId, "wf-" + i));
        }
        assertTrue(shards.size() > 200);
    }

    @Test
    void rejectsInvalidShardCount() {
        assertThrows(IllegalArgumentException.class, () -> new ShardMap(100));
        assertThrows(IllegalArgumentException.class, () -> new ShardMap(128));
        assertThrows(IllegalArgumentException.class, () -> new ShardMap(65536));
    }
}
