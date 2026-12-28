package io.fuseflow.persistence.routing;

import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ShardChecksum;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.ShardSnapshot;
import io.fuseflow.persistence.spi.model.ShardState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Online execution shard-group changes. Plans a ring change into {@code shard_placement} and
 * advances pending {@code shard_moves} through fence, copy, verify, flip, and old-row delete.
 * Each state is persisted, so a restarted worker resumes from the recorded state.
 */
public final class ShardMoveWorker {

    private static final Logger log = LoggerFactory.getLogger(ShardMoveWorker.class);
    public static final int DEFAULT_WAVE_SIZE = 8;
    public static final Duration DEFAULT_SAFETY_WINDOW = Duration.ofSeconds(30);

    private final MetadataStore metadataStore;
    private final ShardPlanner planner;
    private final Map<String, ExecutionStore> groupStores;
    private final Clock clock;
    private final Duration safetyWindow;
    private final int waveSize;

    public ShardMoveWorker(
            MetadataStore metadataStore,
            Map<String, ExecutionStore> groupStores,
            Clock clock,
            Duration safetyWindow,
            int waveSize) {
        if (metadataStore == null) {
            throw new IllegalArgumentException("metadataStore is required");
        }
        if (groupStores == null || groupStores.isEmpty()) {
            throw new IllegalArgumentException("At least one execution group store is required");
        }
        this.metadataStore = metadataStore;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        this.planner = new ShardPlanner(metadataStore, this.clock);
        this.groupStores = Map.copyOf(groupStores);
        this.safetyWindow =
                safetyWindow == null || safetyWindow.isNegative()
                        ? DEFAULT_SAFETY_WINDOW
                        : safetyWindow;
        this.waveSize = waveSize < 1 ? DEFAULT_WAVE_SIZE : waveSize;
    }

    /**
     * Computes the ring target for every shard, stores the new placement plan, and creates move
     * rows for shards that change group. If a plan is already active, returns its moves again.
     */
    public ShardPlanner.PlanResult planRebalance() {
        return planner.planRebalance();
    }

    /**
     * Selects moves to run now. A specific shard targets its pending move; otherwise active moves
     * are returned up to the max. Failed moves restart only when {@code retryFailed} is true.
     */
    public List<ShardMove> startMoves(Integer shardId, int maxShards, boolean retryFailed) {
        return planner.startMoves(shardId, maxShards, retryFailed);
    }

    /**
     * Advances up to {@code maxMoves} active shard moves by one state step each.
     */
    public int processPending(int maxMoves) {
        int limit = maxMoves < 1 ? waveSize : maxMoves;
        List<ShardMove> active = processableMoves(metadataStore.listShardMoves());
        active.sort(Comparator.comparingInt(ShardMove::shardId));
        int processed = 0;
        for (int i = 0; i < active.size() && processed < limit; i++) {
            try {
                advanceOnce(active.get(i));
                processed++;
            } catch (RuntimeException e) {
                fail(active.get(i), e);
                processed++;
            }
        }
        return processed;
    }

    public int processPending() {
        return processPending(waveSize);
    }

    public boolean hasActiveMoves() {
        return !processableMoves(metadataStore.listShardMoves()).isEmpty();
    }

    private void advanceOnce(ShardMove move) {
        Instant now = clock.instant();
        switch (move.state()) {
            case PLANNED -> {
            }
            case FENCING -> fence(move, now);
            case COPYING -> copy(move, now);
            case VERIFYING -> verifyAndFlip(move, now);
            case FLIPPED -> deleteOldRows(move, now);
            case DONE, FAILED -> {
            }
        }
    }

    private void fence(ShardMove move, Instant now) {
        ExecutionStore from = storeFor(move.fromGroup());
        from.fenceShard(move.shardId());
        boolean advanced =
                metadataStore.updateShardMove(
                        move.moveId(),
                        ShardMove.State.FENCING,
                        ShardMove.State.COPYING,
                        now,
                        null,
                        null,
                        move.attempt() + 1);
        if (advanced) {
            log.info(
                    "Shard move {}: shard {} fenced on {}",
                    move.moveId(),
                    move.shardId(),
                    move.fromGroup());
        }
    }

    private void copy(ShardMove move, Instant now) {
        ExecutionStore from = storeFor(move.fromGroup());
        ExecutionStore to = storeFor(move.toGroup());
        ShardSnapshot snapshot = from.exportShard(move.shardId());
        to.importShard(snapshot);
        boolean advanced =
                metadataStore.updateShardMove(
                        move.moveId(),
                        ShardMove.State.COPYING,
                        ShardMove.State.VERIFYING,
                        now,
                        null,
                        null,
                        move.attempt());
        if (advanced) {
            log.info(
                    "Shard move {}: copied shard {} from {} to {} ({} history events)",
                    move.moveId(),
                    move.shardId(),
                    move.fromGroup(),
                    move.toGroup(),
                    snapshot.historyEvents().size());
        }
    }

    private void verifyAndFlip(ShardMove move, Instant now) {
        ExecutionStore from = storeFor(move.fromGroup());
        ExecutionStore to = storeFor(move.toGroup());
        ShardChecksum source = from.checksumShard(move.shardId());
        ShardChecksum copy = to.checksumShard(move.shardId());
        if (!source.matches(copy)) {
            throw new IllegalStateException(
                    "Shard checksum mismatch for shard "
                            + move.shardId()
                            + ": source="
                            + source
                            + " copy="
                            + copy);
        }
        ShardState sourceState = from.getShardState(move.shardId());
        long oldRange = sourceState == null ? 0L : sourceState.rangeId();
        ShardState activated = to.raiseShardRange(move.shardId(), oldRange + 2);
        if (activated.rangeId() <= oldRange) {
            throw new IllegalStateException(
                    "New shard range did not advance for shard " + move.shardId());
        }
        ClusterMetadata cluster = metadataStore.getClusterMetadata();
        long version = cluster == null ? 1L : cluster.ringVersion();
        metadataStore.flipShardPlacement(
                move.shardId(), move.toGroup(), version, now);
        boolean advanced =
                metadataStore.updateShardMove(
                        move.moveId(),
                        ShardMove.State.VERIFYING,
                        ShardMove.State.FLIPPED,
                        now,
                        null,
                        null,
                        move.attempt());
        if (advanced) {
            log.info(
                    "Shard move {}: flipped shard {} to {} at range {}",
                    move.moveId(),
                    move.shardId(),
                    move.toGroup(),
                    activated.rangeId());
        }
    }

    private void deleteOldRows(ShardMove move, Instant now) {
        if (now.isBefore(move.updatedAt().plus(safetyWindow))) {
            return;
        }
        ExecutionStore from = storeFor(move.fromGroup());
        from.deleteShardData(move.shardId());
        boolean advanced =
                metadataStore.updateShardMove(
                        move.moveId(),
                        ShardMove.State.FLIPPED,
                        ShardMove.State.DONE,
                        now,
                        now,
                        null,
                        move.attempt());
        if (advanced) {
            log.info(
                    "Shard move {}: deleted old rows of shard {} from {}",
                    move.moveId(),
                    move.shardId(),
                    move.fromGroup());
        }
    }

    private void fail(ShardMove move, RuntimeException error) {
        String message = error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
        if (message.length() > 1000) {
            message = message.substring(0, 1000);
        }
        Instant now = clock.instant();
        log.warn(
                "Shard move {} failed for shard {} in state {}",
                move.moveId(),
                move.shardId(),
                move.state(),
                error);
        metadataStore.updateShardMove(
                move.moveId(),
                move.state(),
                ShardMove.State.FAILED,
                now,
                now,
                message,
                move.attempt() + 1);
    }

    private ExecutionStore storeFor(String groupId) {
        ExecutionStore store = groupStores.get(groupId);
        if (store == null) {
            throw new IllegalStateException("No execution store configured for group: " + groupId);
        }
        return store;
    }

    private static List<ShardMove> processableMoves(List<ShardMove> moves) {
        List<ShardMove> active = new ArrayList<>();
        for (ShardMove move : moves) {
            if (!move.state().terminal() && move.state() != ShardMove.State.PLANNED) {
                active.add(move);
            }
        }
        return active;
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

    public Map<String, Object> describeMoves() {
        Map<String, Object> result = new LinkedHashMap<>();
        List<ShardMove> moves = metadataStore.listShardMoves();
        long done = moves.stream().filter(move -> move.state() == ShardMove.State.DONE).count();
        long failed = moves.stream().filter(move -> move.state() == ShardMove.State.FAILED).count();
        result.put("totalMoves", moves.size());
        result.put("doneMoves", done);
        result.put("failedMoves", failed);
        result.put("activeMoves", activeMoves(moves).size());
        return result;
    }
}
