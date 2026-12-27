package io.fuseflow.contracts.model;

/**
 * Sticky queue settings sent by a worker on poll and completion.
 */
public record StickyAttributes(String taskQueue, long scheduleToStartTimeoutMs) {

    public static final long DEFAULT_SCHEDULE_TO_START_TIMEOUT_MS = 5_000;

    public StickyAttributes {
        if (taskQueue == null || taskQueue.isBlank()) {
            throw new IllegalArgumentException("Sticky task queue is required");
        }
        if (scheduleToStartTimeoutMs <= 0) {
            scheduleToStartTimeoutMs = DEFAULT_SCHEDULE_TO_START_TIMEOUT_MS;
        }
    }
}
