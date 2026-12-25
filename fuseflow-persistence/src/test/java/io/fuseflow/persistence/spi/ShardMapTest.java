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
        ShardMap map = new ShardMap(256, 32);
        UUID namespaceId = UUID.randomUUID();
        int shard = map.shardIdFor(namespaceId, "order-123");
        assertEquals(shard, new ShardMap(256, 32).shardIdFor(namespaceId, "order-123"));
        assertTrue(shard >= 0 && shard < 256);
        assertEquals(shard, map.shardIdFor(namespaceId, "order-123"));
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
    void shardGroupMappingByRange() {
        ShardMap map = new ShardMap(512, 256);
        assertEquals(2, map.shardGroupCount());
        assertEquals(0, map.shardGroupFor(0));
        assertEquals(0, map.shardGroupFor(255));
        assertEquals(1, map.shardGroupFor(256));
        assertEquals(1, map.shardGroupFor(511));
        assertEquals(0, map.firstShardIdOfGroup(0));
        assertEquals(256, map.firstShardIdOfGroup(1));
        assertEquals(512, map.endShardIdOfGroup(1));
    }

    @Test
    void distributionCoversAllShards() {
        ShardMap map = new ShardMap(256, 64);
        UUID namespaceId = UUID.randomUUID();
        Set<Integer> shards = new HashSet<>();
        for (int i = 0; i < 2000; i++) {
            shards.add(map.shardIdFor(namespaceId, "wf-" + i));
        }
        assertTrue(shards.size() > 200);
    }

    @Test
    void rejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new ShardMap(100, 10));
        assertThrows(IllegalArgumentException.class, () -> new ShardMap(512, 0));
        assertThrows(IllegalArgumentException.class, () -> new ShardMap(65536, 256));
    }
}
