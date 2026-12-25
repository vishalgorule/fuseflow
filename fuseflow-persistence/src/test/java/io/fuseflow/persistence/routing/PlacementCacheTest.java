package io.fuseflow.persistence.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.ShardPlacement.Status;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class PlacementCacheTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private static ClusterMetadata metadata(long ringVersion) {
        return new ClusterMetadata(UUID.randomUUID(), 256, ringVersion, NOW, "4");
    }

    @Test
    void oneGroupPlacementIsReadFromCache() {
        StubMetadataStore store = new StubMetadataStore();
        store.metadata = metadata(1L);
        store.putPlacement(new ShardPlacement(7, "exec-1", Status.ACTIVE, 1L, NOW));
        ManualClock clock = new ManualClock(NOW);
        PlacementCache cache = new PlacementCache(store, Duration.ofSeconds(2), clock);

        ShardPlacement placement = cache.placementFor(7);
        assertEquals("exec-1", placement.groupId());
        assertEquals(Status.ACTIVE, placement.status());
        assertEquals(1L, cache.ringVersion());
        assertEquals(1, store.placementReads);

        cache.placementFor(7);
        assertEquals(1, store.placementReads, "placement rows stay cached within the interval");
    }

    @Test
    void versionChangeReloadsPlacement() {
        StubMetadataStore store = new StubMetadataStore();
        store.metadata = metadata(1L);
        store.putPlacement(new ShardPlacement(7, "exec-1", Status.ACTIVE, 1L, NOW));
        ManualClock clock = new ManualClock(NOW);
        PlacementCache cache = new PlacementCache(store, Duration.ofSeconds(2), clock);
        assertEquals("exec-1", cache.placementFor(7).groupId());

        store.metadata = metadata(2L);
        store.putPlacement(new ShardPlacement(7, "exec-2", Status.ACTIVE, 2L, NOW));
        cache.refreshIfVersionChanged();
        assertEquals("exec-2", cache.placementFor(7).groupId());
        assertEquals(2L, cache.ringVersion());
        assertTrue(store.placementReads >= 2);
    }

    @Test
    void intervalElapsedChecksVersionAndReloads() {
        StubMetadataStore store = new StubMetadataStore();
        store.metadata = metadata(1L);
        store.putPlacement(new ShardPlacement(7, "exec-1", Status.ACTIVE, 1L, NOW));
        ManualClock clock = new ManualClock(NOW);
        PlacementCache cache = new PlacementCache(store, Duration.ofSeconds(2), clock);
        assertEquals("exec-1", cache.placementFor(7).groupId());

        store.metadata = metadata(2L);
        store.putPlacement(new ShardPlacement(7, "exec-2", Status.ACTIVE, 2L, NOW));
        clock.advance(Duration.ofSeconds(3));
        assertEquals("exec-2", cache.placementFor(7).groupId());
    }

    @Test
    void missingPlacementFailsAsNotFound() {
        StubMetadataStore store = new StubMetadataStore();
        store.metadata = metadata(1L);
        PlacementCache cache = new PlacementCache(store, Duration.ofSeconds(2), new ManualClock(NOW));
        assertThrows(StoreException.NotFound.class, () -> cache.placementFor(99));

        store.metadata = null;
        PlacementCache empty = new PlacementCache(store, Duration.ofSeconds(2), new ManualClock(NOW));
        assertThrows(StoreException.NotFound.class, () -> empty.placementFor(7));
    }
}
