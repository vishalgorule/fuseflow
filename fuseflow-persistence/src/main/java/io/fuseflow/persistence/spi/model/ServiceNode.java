package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * Service node membership record.
 */
public record ServiceNode(
        String nodeId, NodeRole role, String address, Instant heartbeatAt, String metadataJson) {

    public enum NodeRole {
        API,
        HISTORY,
        MATCHING,
        INTERNAL_WORKER,
        DASHBOARD
    }
}
