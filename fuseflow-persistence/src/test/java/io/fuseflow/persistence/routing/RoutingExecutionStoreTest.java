package io.fuseflow.persistence.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.ShardPlacement.Status;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class RoutingExecutionStoreTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private static ClusterMetadata metadata(long ringVersion) {
        return new ClusterMetadata(UUID.randomUUID(), 256, ringVersion, NOW, "4");
    }

    private static ShardPlacement placement(
            int shardId, String groupId, Status status, long version) {
        return new ShardPlacement(shardId, groupId, status, version, NOW);
    }

    private static RoutingExecutionStore routingStore(
            StubMetadataStore metadata,
            RecordingExecutionStore group1,
            RecordingExecutionStore group2) {
        PlacementCache cache =
                new PlacementCache(metadata, Duration.ofSeconds(2), new ManualClock(NOW));
        return new RoutingExecutionStore(cache, Map.of(group1.groupId, group1, group2.groupId, group2));
    }

    @Test
    void routesCallsToTheGroupInPlacement() {
        StubMetadataStore metadata = new StubMetadataStore();
        metadata.metadata = metadata(1L);
        metadata.putPlacement(placement(1, "exec-1", Status.ACTIVE, 1L));
        metadata.putPlacement(placement(2, "exec-2", Status.ACTIVE, 1L));
        RecordingExecutionStore group1 = new RecordingExecutionStore("exec-1");
        RecordingExecutionStore group2 = new RecordingExecutionStore("exec-2");
        RoutingExecutionStore routing = routingStore(metadata, group1, group2);

        assertNotNull(routing.claimShard(1, "node-a", Duration.ofSeconds(20)));
        assertEquals(List.of("claimShard:1"), group1.calls);

        routing.getShardState(2);
        assertEquals(List.of("getShardState:2"), group2.calls);

        int renewed =
                routing.renewShards(
                        "node-a",
                        List.of(new ShardLease(1, 1L), new ShardLease(2, 1L)),
                        Duration.ofSeconds(20));
        assertEquals(2, renewed);
        assertEquals(List.of("renewShards:1"), group1.calls.subList(1, 2));
        assertEquals(List.of("renewShards:1"), group2.calls.subList(1, 2));
        assertEquals(List.of(new ShardLease(1, 1L)), group1.renewedLeases);
        assertEquals(List.of(new ShardLease(2, 1L)), group2.renewedLeases);

        routing.appendShardTasks(1, List.of());
        routing.completeShardTask(2, 11L, null);
        assertTrue(group1.calls.contains("appendShardTasks:1"));
        assertTrue(group2.calls.contains("completeShardTask:2:11"));
    }

    @Test
    void movingShardIsNotClaimedAndCallsFailAsFenced() {
        StubMetadataStore metadata = new StubMetadataStore();
        metadata.metadata = metadata(1L);
        metadata.putPlacement(placement(5, "exec-1", Status.MOVING, 2L));
        RecordingExecutionStore group1 = new RecordingExecutionStore("exec-1");
        RecordingExecutionStore group2 = new RecordingExecutionStore("exec-2");
        RoutingExecutionStore routing = routingStore(metadata, group1, group2);

        assertNull(routing.claimShard(5, "node-a", Duration.ofSeconds(20)));
        assertThrows(StoreException.Fenced.class, () -> routing.getShardState(5));
        assertThrows(
                StoreException.Fenced.class,
                () -> routing.releaseShard(5, "node-a", 1L));
        assertEquals(
                0,
                routing.renewShards(
                        "node-a", List.of(new ShardLease(5, 1L)), Duration.ofSeconds(20)));
        assertTrue(group1.calls.isEmpty());
        assertTrue(group2.calls.isEmpty());
    }

    @Test
    void versionChangeRoutesToTheNewGroup() {
        StubMetadataStore metadata = new StubMetadataStore();
        metadata.metadata = metadata(1L);
        metadata.putPlacement(placement(7, "exec-1", Status.ACTIVE, 1L));
        RecordingExecutionStore group1 = new RecordingExecutionStore("exec-1");
        RecordingExecutionStore group2 = new RecordingExecutionStore("exec-2");
        PlacementCache cache =
                new PlacementCache(metadata, Duration.ofSeconds(2), new ManualClock(NOW));
        RoutingExecutionStore routing =
                new RoutingExecutionStore(
                        cache, Map.of(group1.groupId, group1, group2.groupId, group2));

        routing.claimShard(7, "node-a", Duration.ofSeconds(20));
        assertEquals(List.of("claimShard:7"), group1.calls);

        metadata.metadata = metadata(2L);
        metadata.putPlacement(placement(7, "exec-2", Status.ACTIVE, 2L));
        cache.refreshIfVersionChanged();

        routing.claimShard(7, "node-a", Duration.ofSeconds(20));
        assertEquals(List.of("claimShard:7"), group2.calls);
    }

    @Test
    void missingPlacementOrGroupFails() {
        StubMetadataStore metadata = new StubMetadataStore();
        metadata.metadata = metadata(1L);
        metadata.putPlacement(placement(3, "exec-missing", Status.ACTIVE, 1L));
        RecordingExecutionStore group1 = new RecordingExecutionStore("exec-1");
        RecordingExecutionStore group2 = new RecordingExecutionStore("exec-2");
        RoutingExecutionStore routing = routingStore(metadata, group1, group2);
        assertThrows(StoreException.NotFound.class, () -> routing.getShardState(99));
        assertThrows(IllegalStateException.class, () -> routing.getShardState(3));
    }
}
