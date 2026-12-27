package io.fuseflow.persistence.spi.model;

import io.fuseflow.contracts.model.HistoryEvent;

import java.util.List;

/**
 * Execution metadata, latest snapshot (nullable), and history events after the snapshot.
 */
public record ExecutionLoad(
        ExecutionRecord execution, ExecutionSnapshot snapshot, List<HistoryEvent> events) {
}
