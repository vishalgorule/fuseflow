package io.fuseflow.api.commands;

/**
 * Commands accepted by the namespace API service. REST and gRPC adapters build these records.
 */
public final class NamespaceCommands {

    private NamespaceCommands() {
    }

    public record Create(
            String name,
            String description,
            String ownerEmail,
            Integer retentionDays,
            Integer apiRateLimitRps,
            Integer taskQueueRateLimitOps,
            Boolean historyArchival,
            Boolean visibilityArchival,
            String archivalUri) {
    }

    public record Update(
            String description,
            String ownerEmail,
            Integer retentionDays,
            Integer apiRateLimitRps,
            Integer taskQueueRateLimitOps,
            Boolean historyArchival,
            Boolean visibilityArchival,
            String archivalUri) {
    }
}
