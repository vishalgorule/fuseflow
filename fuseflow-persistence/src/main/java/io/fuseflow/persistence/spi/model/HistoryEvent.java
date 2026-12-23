package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * Immutable history event. {@code dataJson} holds the event payload as JSON.
 */
public record HistoryEvent(long eventId, Instant eventTime, String eventType, String dataJson) {
}
