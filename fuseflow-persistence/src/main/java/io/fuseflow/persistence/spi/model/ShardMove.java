package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * One shard move from an old execution shard group to a new one. The move worker advances the
 * state machine and can resume from any non-terminal state after a crash.
 */
public record ShardMove(
        UUID moveId,
        int shardId,
        String fromGroup,
        String toGroup,
        State state,
        Instant startedAt,
        Instant finishedAt,
        Instant updatedAt,
        int attempt,
        String error) {

    public enum State {
        PLANNED,
        FENCING,
        COPYING,
        VERIFYING,
        FLIPPED,
        DONE,
        FAILED;

        public boolean terminal() {
            return this == DONE || this == FAILED;
        }
    }

    public ShardMove withState(State next, Instant now, Instant finished, String errorText) {
        return new ShardMove(
                moveId,
                shardId,
                fromGroup,
                toGroup,
                next,
                startedAt,
                finished,
                now,
                attempt,
                errorText);
    }

    public ShardMove retry(Instant now) {
        return new ShardMove(
                moveId,
                shardId,
                fromGroup,
                toGroup,
                State.FENCING,
                startedAt,
                null,
                now,
                attempt,
                null);
    }
}
