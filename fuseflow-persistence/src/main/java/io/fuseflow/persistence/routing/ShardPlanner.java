package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.ShardPlacement;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Metadata-only shard topology operations: adding a group, planning placement changes, and
 * selecting moves to run. It needs no execution store connections, so the API service can use it.
 */
public final class ShardPlanner {

    public record PlanResult(
            long ringVersion,
            int shardCount,
            int movedShards,
            List<ShardMove> moves) {
    }

    private final MetadataStore metadataStore;
    private final Clock clock;

    public ShardPlanner(MetadataStore metadataStore, Clock clock) {
        if (metadataStore == null) {
            throw new IllegalArgumentException("metadataStore is required");
        }
        this.metadataStore = metadataStore;
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    public ClusterMetadata addShardGroup(String groupId, String endpoint, int weight) {
        String id = groupId == null ? "" : groupId.trim();
        String targetEndpoint = endpoint == null ? "" : endpoint.trim();
        if (id.isEmpty()) {
            throw new StoreException.InvalidArgument("groupId is required");
        }
        if (targetEndpoint.isEmpty()) {
            throw new StoreException.InvalidArgument("endpoint is required");
        }
        int effectiveWeight = weight <= 0 ? ShardRing.DEFAULT_WEIGHT : weight;
        ClusterMetadata current = metadataStore.getClusterMetadata();
        if (current == null) {
            throw new StoreException.NotFound("Cluster topology is not initialized");
        }
        for (ShardGroup group : metadataStore.listShardGroups()) {
            if (group.groupId().equals(id)) {
                throw new StoreException.AlreadyExists("Shard group already exists: " + id);
            }
        }
        if (!activeMoves(metadataStore.listShardMoves()).isEmpty()) {
            throw new StoreException.Conflict(
                    "Shard moves are active; finish them before adding a shard group");
        }
        ShardGroup group =
                new ShardGroup(
                        id,
                        targetEndpoint,
                        effectiveWeight,
                        ShardGroup.Status.ACTIVE,
                        clock.instant());
        return metadataStore.addShardGroup(group, current.ringVersion());
    }

    public PlanResult planRebalance() {
        ClusterMetadata metadata = metadataStore.getClusterMetadata();
        if (metadata == null) {
            throw new StoreException.NotFound("Cluster topology is not initialized");
        }
        List<ShardMove> existing = metadataStore.listShardMoves();
        List<ShardMove> active = activeMoves(existing);
        if (!active.isEmpty()) {
            return new PlanResult(
                    metadata.ringVersion(), metadata.shardCount(), active.size(), active);
        }
        List<ShardGroup> groups = metadataStore.listShardGroups();
        ShardRing ring = new ShardRing(groups);
        Map<Integer, String> target = ring.plan(metadata.shardCount());
        Map<Integer, ShardPlacement> current = new HashMap<>();
        for (ShardPlacement placement : metadataStore.listShardPlacements()) {
            current.put(placement.shardId(), placement);
        }
        Instant now = clock.instant();
        List<ShardPlacement> placements = new ArrayList<>(metadata.shardCount());
        List<ShardMove> newMoves = new ArrayList<>();
        int changed = 0;
        for (int shardId = 0; shardId < metadata.shardCount(); shardId++) {
            ShardPlacement placement = current.get(shardId);
            String fromGroup = placement == null ? null : placement.groupId();
            String toGroup = target.get(shardId);
            if (fromGroup == null) {
                placements.add(
                        new ShardPlacement(
                                shardId,
                                toGroup,
                                ShardPlacement.Status.ACTIVE,
                                metadata.ringVersion(),
                                now));
                continue;
            }
            if (fromGroup.equals(toGroup)) {
                placements.add(
                        new ShardPlacement(
                                shardId,
                                fromGroup,
                                ShardPlacement.Status.ACTIVE,
                                metadata.ringVersion(),
                                now));
                continue;
            }
            changed++;
            placements.add(
                    new ShardPlacement(
                            shardId,
                            fromGroup,
                            ShardPlacement.Status.MOVING,
                            metadata.ringVersion(),
                            now));
            newMoves.add(
                    new ShardMove(
                            UUID.randomUUID(),
                            shardId,
                            fromGroup,
                            toGroup,
                            ShardMove.State.PLANNED,
                            now,
                            null,
                            now,
                            0,
                            null));
        }
        metadataStore.applyShardPlan(metadata.ringVersion(), placements, newMoves);
        List<ShardMove> activeAfter = activeMoves(metadataStore.listShardMoves());
        return new PlanResult(
                metadata.ringVersion(), metadata.shardCount(), changed, activeAfter);
    }

    public List<ShardMove> startMoves(Integer shardId, int maxShards, boolean retryFailed) {
        Instant now = clock.instant();
        List<ShardMove> all = metadataStore.listShardMoves();
        List<ShardMove> selected = new ArrayList<>();
        if (shardId != null) {
            ShardMove match = null;
            for (ShardMove move : all) {
                if (move.shardId() == shardId && !move.state().terminal()) {
                    match = activate(move, retryFailed, now);
                    break;
                }
            }
            if (match == null) {
                for (ShardMove move : all) {
                    if (move.shardId() == shardId && move.state() == ShardMove.State.FAILED) {
                        match =
                                retryFailed
                                        ? metadataStore.retryShardMove(move.moveId(), now)
                                        : move;
                        break;
                    }
                }
            }
            if (match == null) {
                throw new StoreException.NotFound("No shard move for shard " + shardId);
            }
            selected.add(match);
            return List.copyOf(selected);
        }
        int limit = maxShards > 0 ? maxShards : ShardMoveWorker.DEFAULT_WAVE_SIZE;
        for (ShardMove move : all) {
            if (selected.size() >= limit) {
                break;
            }
            if (!move.state().terminal()) {
                selected.add(activate(move, retryFailed, now));
            } else if (move.state() == ShardMove.State.FAILED && retryFailed) {
                selected.add(metadataStore.retryShardMove(move.moveId(), now));
            }
        }
        selected.sort(Comparator.comparingInt(ShardMove::shardId));
        return List.copyOf(selected);
    }

    private ShardMove activate(ShardMove move, boolean retryFailed, Instant now) {
        if (move.state() == ShardMove.State.PLANNED) {
            return metadataStore.startShardMove(move.moveId(), now);
        }
        if (move.state() == ShardMove.State.FAILED) {
            return retryFailed ? metadataStore.retryShardMove(move.moveId(), now) : move;
        }
        return move;
    }

    private static List<ShardMove> activeMoves(List<ShardMove> moves) {
        List<ShardMove> active = new ArrayList<>();
        for (ShardMove move : moves) {
            if (!move.state().terminal()) {
                active.add(move);
            }
        }
        return active;
    }
}
