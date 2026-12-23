package io.fuseflow.persistence.spi.model;

/**
 * New versions after a successful transition write.
 */
public record ExecutionUpdateResult(long nextEventId, long recordVersion) {
}
