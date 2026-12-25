package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.migration.SchemaReadiness;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardPlacement;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Seeds the shard group registry and initial placement when a cluster has no topology metadata yet.
 * An existing cluster is returned unchanged.
 */
public final class ClusterBootstrap {

    private ClusterBootstrap() {
    }

    public static ClusterMetadata ensureInitialized(
            MetadataStore metadataStore, int shardCount, List<ShardGroup> groups, Instant now) {
        ClusterMetadata existing = metadataStore.getClusterMetadata();
        if (existing != null) {
            return existing;
        }
        ShardRing ring = new ShardRing(groups);
        Map<Integer, String> target = ring.plan(shardCount);
        long ringVersion = 1L;
        Instant createdAt = now == null ? Instant.now() : now;
        List<ShardPlacement> placements = new ArrayList<>(target.size());
        for (Map.Entry<Integer, String> entry : target.entrySet()) {
            placements.add(
                    new ShardPlacement(
                            entry.getKey(),
                            entry.getValue(),
                            ShardPlacement.Status.ACTIVE,
                            ringVersion,
                            createdAt));
        }
        ClusterMetadata metadata =
                new ClusterMetadata(
                        UUID.randomUUID(),
                        shardCount,
                        ringVersion,
                        createdAt,
                        SchemaReadiness.EXPECTED_SCHEMA_VERSION);
        return metadataStore.createClusterIfAbsent(metadata, groups, placements);
    }
}
