package io.fuseflow.matching.engine;

import io.fuseflow.persistence.spi.StoreException;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Fixed-window per-second operation limiter for queues and namespaces.
 */
final class RateLimiter {

    private static final class Window {
        private long second;
        private long count;

        private Window(long second) {
            this.second = second;
        }
    }

    private final Map<String, Window> windows = new ConcurrentHashMap<>();

    void acquire(String key, int limit, long epochSecond) {
        if (limit <= 0) {
            return;
        }
        Window window = windows.computeIfAbsent(key, ignored -> new Window(epochSecond));
        synchronized (window) {
            if (window.second != epochSecond) {
                window.second = epochSecond;
                window.count = 0;
            }
            if (window.count >= limit) {
                throw new StoreException.ResourceExhausted(
                        "Task queue operation rate limit exceeded for " + key);
            }
            window.count++;
        }
    }

    void reset() {
        windows.clear();
    }
}
