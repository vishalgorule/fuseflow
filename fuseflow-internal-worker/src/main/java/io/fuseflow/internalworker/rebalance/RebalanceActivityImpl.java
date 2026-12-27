package io.fuseflow.internalworker.rebalance;

import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One rebalance pass: even round-robin assignment over live nodes, release mismatches up to the
 * per-pass caps, and let target nodes claim lazily.
 */
public final class RebalanceActivityImpl implements RebalanceActivity {

    private static final Logger log = LoggerFactory.getLogger(RebalanceActivityImpl.class);

    private final MetadataStore metadataStore;
    private final ExecutionStore executionStore;
    private final TaskStore taskStore;
    private final Clock clock;

    public RebalanceActivityImpl(
            MetadataStore metadataStore,
            ExecutionStore executionStore,
            TaskStore taskStore,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.executionStore = executionStore;
        this.taskStore = taskStore;
        this.clock = clock;
    }

    @Override
    public Map<String, Object> rebalance(Map<String, Object> input) {
        Map<String, Object> safe = input == null ? Map.of() : input;
        Instant now = clock.instant();
        long heartbeatTtlMs = longValue(safe.get("heartbeatTtlMs"), 20_000L);
        int maxShardReleases = (int) longValue(safe.get("maxShardReleases"), 16L);
        int maxPartitionReleases = (int) longValue(safe.get("maxPartitionReleases"), 100L);
        List<ServiceNode> liveNodes =
                metadataStore.listLiveNodes(now.minusMillis(Math.max(0, heartbeatTtlMs)));
        List<String> historyNodes = new ArrayList<>();
        List<String> matchingNodes = new ArrayList<>();
        for (ServiceNode node : liveNodes) {
            if (node.role() == ServiceNode.NodeRole.HISTORY) {
                historyNodes.add(node.nodeId());
            } else if (node.role() == ServiceNode.NodeRole.MATCHING) {
                matchingNodes.add(node.nodeId());
            }
        }
        historyNodes.sort(Comparator.naturalOrder());
        matchingNodes.sort(Comparator.naturalOrder());

        int releasedShards = 0;
        if (!historyNodes.isEmpty()) {
            List<ShardState> shards = new ArrayList<>(executionStore.listShardStates());
            shards.sort(Comparator.comparingInt(ShardState::shardId));
            for (int i = 0; i < shards.size() && releasedShards < maxShardReleases; i++) {
                ShardState state = shards.get(i);
                if (state.ownerId() == null) {
                    continue;
                }
                String target = historyNodes.get(i % historyNodes.size());
                if (target.equals(state.ownerId())) {
                    continue;
                }
                try {
                    if (executionStore.releaseShard(
                            state.shardId(), state.ownerId(), state.rangeId())) {
                        releasedShards++;
                    }
                } catch (RuntimeException e) {
                    log.warn("Failed to release shard {} during rebalance", state.shardId(), e);
                }
            }
        }

        int releasedPartitions = 0;
        if (!matchingNodes.isEmpty()) {
            List<Partition> partitions = new ArrayList<>(taskStore.listAllPartitions());
            partitions.sort(
                    Comparator.comparing((Partition p) -> p.namespaceId().toString())
                            .thenComparing(Partition::queueName)
                            .thenComparing(Partition::partitionKey));
            for (int i = 0; i < partitions.size() && releasedPartitions < maxPartitionReleases; i++) {
                Partition partition = partitions.get(i);
                if (partition.ownerId() == null) {
                    continue;
                }
                String target = matchingNodes.get(i % matchingNodes.size());
                if (target.equals(partition.ownerId())) {
                    continue;
                }
                try {
                    if (taskStore.releasePartition(
                            partition.namespaceId(),
                            partition.queueName(),
                            partition.partitionKey(),
                            partition.ownerId(),
                            partition.rangeId())) {
                        releasedPartitions++;
                    }
                } catch (RuntimeException e) {
                    log.warn(
                            "Failed to release partition {}/{} during rebalance",
                            partition.queueName(),
                            partition.partitionKey(),
                            e);
                }
            }
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("nowEpochMs", now.toEpochMilli());
        result.put("releasedShards", releasedShards);
        result.put("releasedPartitions", releasedPartitions);
        result.put("liveHistoryNodes", historyNodes.size());
        result.put("liveMatchingNodes", matchingNodes.size());
        return result;
    }

    private static long longValue(Object value, long fallback) {
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
