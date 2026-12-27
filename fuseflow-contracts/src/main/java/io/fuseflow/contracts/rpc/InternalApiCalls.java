package io.fuseflow.contracts.rpc;

import java.time.Instant;
import java.util.UUID;

/**
 * Request and response payloads for API internal calls used by fuseflow-internal-worker.
 */
public final class InternalApiCalls {

    private InternalApiCalls() {
    }

    public record NamespaceRef(UUID namespaceId, String name) {
    }

    public record ScheduleRef(UUID namespaceId, String scheduleId) {
    }

    public record ScheduleRunRef(UUID namespaceId, String scheduleId, String fireKey) {
    }

    public record ScheduleRunPayload(Object run) {
    }

    public record ScheduleStateSync(
            UUID namespaceId,
            String scheduleId,
            boolean paused,
            Instant lastFireTime,
            Instant nextFireTime,
            long nowEpochMs) {
    }

    public record Exists(boolean exists) {
    }

    public record ScheduleStateResult(long nowEpochMs) {
    }

    public record NamespaceResult(String namespaceId, String name) {
    }
}
