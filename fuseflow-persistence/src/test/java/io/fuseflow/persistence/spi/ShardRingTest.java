package io.fuseflow.persistence.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardGroup.Status;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class ShardRingTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private static ShardGroup group(String groupId, Status status) {
        return new ShardGroup(groupId, "jdbc:postgresql://db/" + groupId, 256, status, NOW);
    }

    @Test
    void oneGroupOwnsEveryShard() {
        ShardRing ring = new ShardRing(List.of(group("exec-1", Status.ACTIVE)));
        for (int shardId = 0; shardId < 256; shardId++) {
            assertEquals("exec-1", ring.groupForShard(shardId));
        }
        Map<Integer, String> plan = ring.plan(256);
        assertEquals(256, plan.size());
        assertTrue(plan.values().stream().allMatch("exec-1"::equals));
    }

    @Test
    void sameGroupsProduceSameMapping() {
        List<ShardGroup> groups =
                List.of(
                        group("exec-1", Status.ACTIVE),
                        group("exec-2", Status.ACTIVE),
                        group("exec-3", Status.ACTIVE));
        ShardRing first = new ShardRing(groups);
        ShardRing second = new ShardRing(List.of(groups.get(2), groups.get(0), groups.get(1)));
        for (int shardId = 0; shardId < 512; shardId++) {
            assertEquals(first.groupForShard(shardId), second.groupForShard(shardId));
        }
    }

    @Test
    void addingAGroupMovesShardsOnlyToTheNewGroup() {
        ShardRing two =
                new ShardRing(
                        List.of(group("exec-1", Status.ACTIVE), group("exec-2", Status.ACTIVE)));
        ShardRing three =
                new ShardRing(
                        List.of(
                                group("exec-1", Status.ACTIVE),
                                group("exec-2", Status.ACTIVE),
                                group("exec-3", Status.ACTIVE)));
        int shardCount = 1024;
        int moved = 0;
        for (int shardId = 0; shardId < shardCount; shardId++) {
            String before = two.groupForShard(shardId);
            String after = three.groupForShard(shardId);
            if (!before.equals(after)) {
                moved++;
                assertEquals("exec-3", after);
                assertNotEquals("exec-3", before);
            }
        }
        assertTrue(moved > 200 && moved < 500, "moved shards: " + moved);
    }

    @Test
    void ignoresGroupsThatAreNotActive() {
        ShardRing ring =
                new ShardRing(
                        List.of(
                                group("exec-1", Status.ACTIVE),
                                group("exec-2", Status.DRAINING),
                                group("exec-3", Status.RETIRED)));
        for (int shardId = 0; shardId < 256; shardId++) {
            assertEquals("exec-1", ring.groupForShard(shardId));
        }
    }

    @Test
    void rejectsInvalidRingConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new ShardRing(List.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ShardRing(List.of(group("exec-1", Status.DRAINING))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ShardRing(
                                List.of(
                                        new ShardGroup(
                                                "exec-1",
                                                "local",
                                                0,
                                                Status.ACTIVE,
                                                NOW))));
    }
}
