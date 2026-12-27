package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.HistoryEvent;

import java.util.List;
import java.util.UUID;

/**
 * Prepared close of the current open run for the TERMINATE_EXISTING conflict policy. The caller
 * loads the current run, builds the close event, snapshot, and shard tasks, and passes them to
 * {@link io.fuseflow.persistence.spi.ExecutionStore#createExecution(CreateExecutionRequest)}. The
 * store applies them in the same transaction as the new run and rejects a stale plan with
 * {@link io.fuseflow.persistence.spi.StoreException.Conflict}.
 */
public record ExistingRunTermination(
        UUID runId,
        long expectedNextEventId,
        long expectedRecordVersion,
        HistoryEvent event,
        ExecutionSnapshot snapshot,
        List<ShardTask> tasks) {

    public ExistingRunTermination {
        if (event == null) {
            throw new IllegalArgumentException("event is required");
        }
        tasks = tasks == null ? List.of() : List.copyOf(tasks);
    }
}
