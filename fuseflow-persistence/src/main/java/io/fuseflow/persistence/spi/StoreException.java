package io.fuseflow.persistence.spi;

/**
 * Base exception for storage SPI operations.
 */
public class StoreException extends RuntimeException {

    public StoreException(String message) {
        super(message);
    }

    public StoreException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * A conditional write did not match the expected execution version or event counter.
     */
    public static class Conflict extends StoreException {
        public Conflict(String message) {
            super(message);
        }
    }

    /**
     * The caller does not own the current lease (stale fencing token).
     */
    public static class Fenced extends StoreException {
        public Fenced(String message) {
            super(message);
        }
    }

    /**
     * The requested record does not exist.
     */
    public static class NotFound extends StoreException {
        public NotFound(String message) {
            super(message);
        }
    }

    /**
     * A record with the same unique key already exists.
     */
    public static class AlreadyExists extends StoreException {
        public AlreadyExists(String message) {
            super(message);
        }
    }

    /**
     * A quota or backlog cap was exceeded.
     */
    public static class ResourceExhausted extends StoreException {
        public ResourceExhausted(String message) {
            super(message);
        }
    }

    /**
     * The request is malformed or fails validation.
     */
    public static class InvalidArgument extends StoreException {
        public InvalidArgument(String message) {
            super(message);
        }
    }
}
