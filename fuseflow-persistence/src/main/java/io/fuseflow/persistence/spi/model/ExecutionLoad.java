package io.fuseflow.persistence.spi.model;

import java.util.List;

/**
 * Execution metadata, latest snapshot (nullable), and history events after the snapshot.
 */
public record ExecutionLoad(
        ExecutionRecord execution, ExecutionSnapshot snapshot, List<HistoryEvent> events) {
}
