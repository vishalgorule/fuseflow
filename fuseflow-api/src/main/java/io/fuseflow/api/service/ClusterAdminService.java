package io.fuseflow.api.service;

import io.fuseflow.persistence.routing.ShardPlanner;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.ShardPlacement;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Cluster operations shared by REST and gRPC: describe topology, add a shard group, plan a
 * rebalance, and start or resume shard moves.
 */
@Service
public class ClusterAdminService {

    private final MetadataStore metadataStore;
    private final ShardPlanner planner;
    private final Clock clock;
    private final String preset;

    public ClusterAdminService(
            MetadataStore metadataStore,
            Clock clock,
            @Value("${fuseflow.cluster.preset:}") String preset) {
        this.metadataStore = metadataStore;
        this.clock = clock;
        this.planner = new ShardPlanner(metadataStore, clock);
        this.preset = preset == null ? "" : preset.trim();
    }

    public View describe() {
        ClusterMetadata metadata = metadataStore.getClusterMetadata();
        List<ShardGroup> groups = metadataStore.listShardGroups();
        List<ShardPlacement> placements = metadataStore.listShardPlacements();
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (ShardGroup group : groups) {
            counts.put(group.groupId(), 0);
        }
        for (ShardPlacement placement : placements) {
            counts.merge(placement.groupId(), 1, Integer::sum);
        }
        List<GroupView> groupViews = new ArrayList<>(groups.size());
        for (ShardGroup group : groups) {
            groupViews.add(
                    new GroupView(
                            group.groupId(),
                            group.endpoint(),
                            group.weight(),
                            group.status().name(),
                            group.addedAt(),
                            counts.getOrDefault(group.groupId(), 0)));
        }
        List<MoveView> moves = metadataStore.listShardMoves().stream().map(MoveView::from).toList();
        List<NodeView> nodes =
                metadataStore.listLiveNodes(clock.instant().minusSeconds(60)).stream()
                        .map(NodeView::from)
                        .toList();
        return new View(
                metadata == null ? 0 : metadata.shardCount(),
                metadata == null ? 0L : metadata.ringVersion(),
                preset,
                counts.values().stream().mapToInt(Integer::intValue).sum(),
                groupViews,
                moves,
                nodes);
    }

    public GroupView addShardGroup(String groupId, String endpoint, Integer weight) {
        planner.addShardGroup(groupId, endpoint, weight == null ? 0 : weight);
        ShardGroup group =
                metadataStore.listShardGroups().stream()
                        .filter(item -> item.groupId().equals(groupId.trim()))
                        .findFirst()
                        .orElseThrow();
        long count =
                metadataStore.listShardPlacements().stream()
                        .filter(placement -> placement.groupId().equals(group.groupId()))
                        .count();
        return new GroupView(
                group.groupId(),
                group.endpoint(),
                group.weight(),
                group.status().name(),
                group.addedAt(),
                (int) count);
    }

    public ShardPlanner.PlanResult planRebalance() {
        return planner.planRebalance();
    }

    public List<ShardMove> startMove(Integer shardId, int maxShards, boolean retryFailed) {
        return planner.startMoves(shardId, maxShards, retryFailed);
    }

    public List<ShardGroup> listShardGroups() {
        return metadataStore.listShardGroups();
    }

    public List<ShardMove> listShardMoves() {
        return metadataStore.listShardMoves();
    }

    public record GroupView(
            String groupId,
            String endpoint,
            int weight,
            String status,
            Instant addedAt,
            int shardCount) {
    }

    public record MoveView(
            String moveId,
            int shardId,
            String fromGroup,
            String toGroup,
            String state,
            Instant startedAt,
            Instant finishedAt,
            int attempt,
            String error) {

        static MoveView from(ShardMove move) {
            return new MoveView(
                    move.moveId().toString(),
                    move.shardId(),
                    move.fromGroup(),
                    move.toGroup(),
                    move.state().name(),
                    move.startedAt(),
                    move.finishedAt(),
                    move.attempt(),
                    move.error());
        }
    }

    public record NodeView(
            String nodeId, String role, String address, Instant heartbeatAt) {

        static NodeView from(ServiceNode node) {
            return new NodeView(
                    node.nodeId(), node.role().name(), node.address(), node.heartbeatAt());
        }
    }

    public record View(
            int shardCount,
            long ringVersion,
            String preset,
            int placedShards,
            List<GroupView> shardGroups,
            List<MoveView> shardMoves,
            List<NodeView> nodes) {
    }
}
