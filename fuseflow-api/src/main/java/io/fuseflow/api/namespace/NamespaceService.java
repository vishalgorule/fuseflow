package io.fuseflow.api.namespace;

import io.fuseflow.api.client.HistoryClient;
import io.fuseflow.api.client.MatchingClient;
import io.fuseflow.api.schedule.ScheduleManager;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.api.support.SystemNamespaces;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Namespace.NamespaceStatus;
import io.fuseflow.persistence.spi.model.Schedule;

import org.springframework.stereotype.Service;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Namespace admin operations shared by REST controllers and gRPC OperatorService.
 */
@Service
public class NamespaceService {

    private static final Pattern NAME_PATTERN =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,63}");

    private final MetadataStore metadataStore;
    private final NamespaceLookup namespaceLookup;
    private final HistoryClient historyClient;
    private final MatchingClient matchingClient;
    private final Clock clock;

    public NamespaceService(
            MetadataStore metadataStore,
            NamespaceLookup namespaceLookup,
            HistoryClient historyClient,
            MatchingClient matchingClient,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.namespaceLookup = namespaceLookup;
        this.historyClient = historyClient;
        this.matchingClient = matchingClient;
        this.clock = clock;
    }

    public Namespace create(CreateCommand command) {
        if (command == null
                || command.name() == null
                || !NAME_PATTERN.matcher(command.name()).matches()) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT,
                    "Namespace name must match [A-Za-z0-9][A-Za-z0-9_-]{0,63}");
        }
        int retentionDays =
                command.retentionDays() == null ? 30 : command.retentionDays();
        validateRetention(retentionDays);
        int apiRateLimit =
                command.apiRateLimitRps() == null ? 0 : command.apiRateLimitRps();
        int queueRateLimit =
                command.taskQueueRateLimitOps() == null
                        ? 0
                        : command.taskQueueRateLimitOps();
        if (apiRateLimit < 0 || queueRateLimit < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Rate limits must not be negative");
        }
        String archivalUri = normalizeArchivalUri(command.archivalUri());
        Instant now = clock.instant();
        Namespace namespace =
                Namespace.builder()
                        .namespaceId(UUID.randomUUID())
                        .name(command.name())
                        .status(NamespaceStatus.REGISTERED)
                        .description(command.description())
                        .ownerEmail(command.ownerEmail())
                        .retentionDays(retentionDays)
                        .apiRateLimitRps(apiRateLimit)
                        .taskQueueRateLimitOps(queueRateLimit)
                        .historyArchival(Boolean.TRUE.equals(command.historyArchival()))
                        .visibilityArchival(Boolean.TRUE.equals(command.visibilityArchival()))
                        .archivalUri(archivalUri)
                        .version(0)
                        .createdAt(now)
                        .updatedAt(now)
                        .build();
        return metadataStore.createNamespace(namespace);
    }

    public List<Namespace> list() {
        return metadataStore.listNamespaces();
    }

    public Namespace get(String namespaceName) {
        return namespaceLookup.require(namespaceName);
    }

    public Namespace getById(UUID namespaceId) {
        return metadataStore.getNamespace(namespaceId);
    }

    public Namespace update(String namespaceName, UpdateCommand command) {
        Namespace existing = namespaceLookup.require(namespaceName);
        UpdateCommand safe = command == null ? new UpdateCommand(null, null, null, null, null, null, null, null) : command;
        int retentionDays =
                safe.retentionDays() == null ? existing.retentionDays() : safe.retentionDays();
        validateRetention(retentionDays);
        int apiRateLimit =
                safe.apiRateLimitRps() == null
                        ? existing.apiRateLimitRps()
                        : safe.apiRateLimitRps();
        int queueRateLimit =
                safe.taskQueueRateLimitOps() == null
                        ? existing.taskQueueRateLimitOps()
                        : safe.taskQueueRateLimitOps();
        if (apiRateLimit < 0 || queueRateLimit < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Rate limits must not be negative");
        }
        Namespace.Builder builder = copyBuilder(existing, clock.instant());
        if (safe.description() != null) {
            builder.description(safe.description());
        }
        if (safe.ownerEmail() != null) {
            builder.ownerEmail(safe.ownerEmail());
        }
        if (safe.retentionDays() != null) {
            builder.retentionDays(safe.retentionDays());
        }
        if (safe.apiRateLimitRps() != null) {
            builder.apiRateLimitRps(safe.apiRateLimitRps());
        }
        if (safe.taskQueueRateLimitOps() != null) {
            builder.taskQueueRateLimitOps(safe.taskQueueRateLimitOps());
        }
        if (safe.historyArchival() != null) {
            builder.historyArchival(safe.historyArchival());
        }
        if (safe.visibilityArchival() != null) {
            builder.visibilityArchival(safe.visibilityArchival());
        }
        if (safe.archivalUri() != null) {
            builder.archivalUri(normalizeArchivalUri(safe.archivalUri()));
        }
        return metadataStore.updateNamespace(builder.build(), existing.version());
    }

    public Namespace deprecate(String namespaceName) {
        Namespace existing = namespaceLookup.require(namespaceName);
        return metadataStore.updateNamespace(
                copyBuilder(existing, clock.instant())
                        .status(NamespaceStatus.DEPRECATED)
                        .build(),
                existing.version());
    }

    public void delete(String namespaceName, boolean force) {
        if (SystemNamespaces.SYSTEM_NAMESPACE.equals(namespaceName)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED,
                    "The fuseflow-system namespace cannot be deleted");
        }
        Namespace namespace = metadataStore.getNamespaceByName(namespaceName);
        if (namespace == null) {
            throw new HistoryException(Code.NOT_FOUND, "Namespace not found: " + namespaceName);
        }
        if (namespace.status() == NamespaceStatus.DELETING && !force) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION,
                    "Namespace is being deleted; retry with force=true");
        }
        UUID namespaceId = namespace.namespaceId();
        if (!force) {
            if (historyClient.countOpenExecutions(namespaceId) > 0) {
                throw new HistoryException(
                        Code.FAILED_PRECONDITION,
                        "Namespace has open executions; terminate them or use force=true");
            }
            if (metadataStore.countSchedules(namespaceId) > 0) {
                throw new HistoryException(
                        Code.FAILED_PRECONDITION,
                        "Namespace has schedules; delete them or use force=true");
            }
        } else if (namespace.status() != NamespaceStatus.DELETING) {
            Namespace deleting =
                    copyBuilder(namespace, clock.instant())
                            .status(NamespaceStatus.DELETING)
                            .build();
            metadataStore.updateNamespace(deleting, namespace.version());
        }

        Namespace system = SystemNamespaces.ensure(metadataStore, clock);
        for (Schedule schedule : metadataStore.listSchedules(namespaceId)) {
            try {
                historyClient.terminateWorkflow(
                        system.namespaceId(),
                        ScheduleManager.scheduleWorkflowId(schedule.scheduleId()),
                        null,
                        "Namespace deleted: " + namespaceName,
                        null,
                        "fuseflow-api");
            } catch (HistoryException e) {
                if (e.code() != Code.NOT_FOUND && e.code() != Code.FAILED_PRECONDITION) {
                    throw e;
                }
            }
        }
        try {
            historyClient.cleanupNamespace(namespaceId, namespaceName);
        } catch (RuntimeException e) {
            throw new HistoryException(
                    Code.UNAVAILABLE, "Namespace cleanup failed, retry: " + e.getMessage());
        }
        matchingClient.deleteNamespaceData(namespaceId);
        metadataStore.deleteNamespace(namespaceId);
    }

    private static Namespace.Builder copyBuilder(Namespace existing, Instant updatedAt) {
        return Namespace.builder()
                .namespaceId(existing.namespaceId())
                .name(existing.name())
                .status(existing.status())
                .description(existing.description())
                .ownerEmail(existing.ownerEmail())
                .retentionDays(existing.retentionDays())
                .apiRateLimitRps(existing.apiRateLimitRps())
                .taskQueueRateLimitOps(existing.taskQueueRateLimitOps())
                .historyArchival(existing.historyArchival())
                .visibilityArchival(existing.visibilityArchival())
                .archivalUri(existing.archivalUri())
                .replicationConfigJson(existing.replicationConfigJson())
                .version(existing.version())
                .createdAt(existing.createdAt())
                .updatedAt(updatedAt);
    }

    private static void validateRetention(int retentionDays) {
        if (retentionDays < 1 || retentionDays > 365) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "retentionDays must be in range 1..365");
        }
    }

    private static String normalizeArchivalUri(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        try {
            URI uri = URI.create(trimmed);
            if (!"s3".equalsIgnoreCase(uri.getScheme())
                    || uri.getHost() == null
                    || uri.getHost().isBlank()
                    || uri.getQuery() != null
                    || uri.getFragment() != null) {
                throw new IllegalArgumentException("invalid archival URI");
            }
            return trimmed;
        } catch (IllegalArgumentException e) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "archivalUri must match s3://<bucket>[/<prefix>]");
        }
    }

    public record CreateCommand(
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

    public record UpdateCommand(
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
