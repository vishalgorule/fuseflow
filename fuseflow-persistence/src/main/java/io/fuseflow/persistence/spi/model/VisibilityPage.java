package io.fuseflow.persistence.spi.model;

import java.util.List;

/**
 * One page of visibility results with an optional next page token.
 */
public record VisibilityPage(List<VisibilityRecord> items, String nextPageToken) {
}
