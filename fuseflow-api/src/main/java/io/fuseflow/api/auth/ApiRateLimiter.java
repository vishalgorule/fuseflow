package io.fuseflow.api.auth;

import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-process fixed-window limiter for per-key and per-namespace API request limits.
 */
@Component
public class ApiRateLimiter {

    private static final class Window {
        long startMillis;
        int count;
    }

    private final ConcurrentMap<String, Window> windows = new ConcurrentHashMap<>();
    private final Clock clock;

    public ApiRateLimiter(Clock clock) {
        this.clock = clock;
    }

    /**
     * Returns 0 when allowed, otherwise the retry delay in seconds.
     */
    public long retryAfterSeconds(String key, int limit, long windowMillis) {
        if (limit <= 0) {
            return 0;
        }
        long now = clock.millis();
        Window window = windows.computeIfAbsent(key, ignored -> new Window());
        synchronized (window) {
            if (now - window.startMillis >= windowMillis) {
                window.startMillis = now;
                window.count = 0;
            }
            if (window.count >= limit) {
                long remaining = windowMillis - (now - window.startMillis);
                return Math.max(1, (remaining + 999) / 1000);
            }
            window.count++;
            return 0;
        }
    }
}
