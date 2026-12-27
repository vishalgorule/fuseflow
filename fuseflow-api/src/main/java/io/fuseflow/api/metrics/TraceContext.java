package io.fuseflow.api.metrics;

/**
 * Request-scoped W3C traceparent propagation for REST and gRPC calls.
 */
public final class TraceContext {

    private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

    private TraceContext() {
    }

    public static void set(String traceparent) {
        if (traceparent == null || traceparent.isBlank()) {
            CURRENT.remove();
        } else {
            CURRENT.set(traceparent.trim());
        }
    }

    public static String current() {
        return CURRENT.get();
    }

    public static void clear() {
        CURRENT.remove();
    }

    public static String traceId(String traceparent) {
        if (traceparent == null) {
            return null;
        }
        String[] parts = traceparent.split("-");
        return parts.length >= 4 && parts[1].length() == 32 ? parts[1] : null;
    }
}
