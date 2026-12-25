package io.fuseflow.history.model;

import io.fuseflow.persistence.spi.model.HistoryEvent;

import java.util.List;

/**
 * One page of immutable history events.
 */
public record WorkflowHistory(List<HistoryEvent> events, String nextPageToken) {
}
