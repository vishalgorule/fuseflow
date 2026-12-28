package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

class ShardOwnershipTest {

    @Test
    void capacityStopsNewClaimsAndTakeoverRespectsLimits() {
        FakeExecutionStore store = new FakeExecutionStore();
        ShardOwnership nodeA = new ShardOwnership(store, "node-a", Duration.ofSeconds(20), 2);
        assertEquals(1L, nodeA.ensureOwned(1));
        assertEquals(1L, nodeA.ensureOwned(2));
        HistoryException full =
                assertThrows(HistoryException.class, () -> nodeA.ensureOwned(3));
        assertEquals(Code.RESOURCE_EXHAUSTED, full.code());
        assertEquals(2, nodeA.ownedShards().size());

        nodeA.releaseAll();
        assertEquals(0, nodeA.ownedShards().size());
        ShardOwnership nodeB = new ShardOwnership(store, "node-b", Duration.ofSeconds(20), 2);
        int claimed =
                nodeB.claimExpired(store.listShardStates(), Instant.now().plusSeconds(60), 1);
        assertEquals(1, claimed);
        assertEquals(1, nodeB.ownedShards().size());
    }
}
