package io.fuseflow.history.engine;

import java.time.Instant;
import java.util.UUID;

/**
 * Alert raised when archival has kept failing past the alert window.
 */
public record RetentionAlert(
        UUID namespaceId,
        String workflowId,
        UUID runId,
        Instant firstFailureAt,
        int attempts,
        String lastError) {
}
