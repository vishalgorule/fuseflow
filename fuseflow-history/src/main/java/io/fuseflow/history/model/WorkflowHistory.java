package io.fuseflow.history.model;

import io.fuseflow.persistence.spi.model.HistoryEvent;

import java.util.List;

/**
 * One page of immutable history events. {@code archived} is true when the events come from the
 * archive store after retention deleted the live run.
 */
public record WorkflowHistory(List<HistoryEvent> events, String nextPageToken, boolean archived) {

    public WorkflowHistory(List<HistoryEvent> events, String nextPageToken) {
        this(events, nextPageToken, false);
    }
}
