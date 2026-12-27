package io.fuseflow.persistence.spi;

/**
 * Transient archival failure. Deletion stops and the archive task retries.
 */
public class ArchivalException extends RuntimeException {

    public ArchivalException(String message) {
        super(message);
    }

    public ArchivalException(String message, Throwable cause) {
        super(message, cause);
    }
}
