package io.fuseflow.api.controller;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.api.namespace.NamespaceService;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Namespace.NamespaceStatus;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Namespace admin REST API (gRPC OperatorService namespace calls use the same operations).
 */
@RestController
@RequestMapping("/v1/admin/namespaces")
public class NamespaceController {

    private static final Pattern NAME_PATTERN = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,63}");

    private final MetadataStore metadataStore;
    private final NamespaceLookup namespaceLookup;
    private final NamespaceService namespaceService;
    private final Clock clock;

    public NamespaceController(
            MetadataStore metadataStore,
            NamespaceLookup namespaceLookup,
            NamespaceService namespaceService,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.namespaceLookup = namespaceLookup;
        this.namespaceService = namespaceService;
        this.clock = clock;
    }

    @PostMapping
    public ResponseEntity<Namespace> create(@RequestBody CreateNamespaceRequest request) {
        if (request == null
                || request.name() == null
                || !NAME_PATTERN.matcher(request.name()).matches()) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Namespace name must match [A-Za-z0-9][A-Za-z0-9_-]{0,63}");
        }
        int retentionDays = request.retentionDays() == null ? 30 : request.retentionDays();
        validateRetention(retentionDays);
        int apiRateLimit = request.apiRateLimitRps() == null ? 0 : request.apiRateLimitRps();
        int queueRateLimit =
                request.taskQueueRateLimitOps() == null ? 0 : request.taskQueueRateLimitOps();
        if (apiRateLimit < 0 || queueRateLimit < 0) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Rate limits must not be negative");
        }
        Instant now = clock.instant();
        Namespace namespace =
                Namespace.builder()
                        .namespaceId(UUID.randomUUID())
                        .name(request.name())
                        .status(NamespaceStatus.REGISTERED)
                        .description(request.description())
                        .ownerEmail(request.ownerEmail())
                        .retentionDays(retentionDays)
                        .apiRateLimitRps(apiRateLimit)
                        .taskQueueRateLimitOps(queueRateLimit)
                        .historyArchival(Boolean.TRUE.equals(request.historyArchival()))
                        .visibilityArchival(Boolean.TRUE.equals(request.visibilityArchival()))
                        .archivalUri(request.archivalUri())
                        .version(0)
                        .createdAt(now)
                        .updatedAt(now)
                        .build();
        return ResponseEntity.status(HttpStatus.CREATED).body(metadataStore.createNamespace(namespace));
    }

    @GetMapping
    public List<Namespace> list() {
        return metadataStore.listNamespaces();
    }

    @GetMapping("/{ns}")
    public Namespace describe(@PathVariable String ns) {
        return namespaceLookup.require(ns);
    }

    @PatchMapping("/{ns}")
    public Namespace update(
            @PathVariable String ns, @RequestBody UpdateNamespaceRequest request) {
        Namespace existing = namespaceLookup.require(ns);
        int retentionDays =
                request.retentionDays() == null ? existing.retentionDays() : request.retentionDays();
        validateRetention(retentionDays);
        Namespace.Builder builder = copyBuilder(existing, clock.instant());
        if (request.description() != null) {
            builder.description(request.description());
        }
        if (request.ownerEmail() != null) {
            builder.ownerEmail(request.ownerEmail());
        }
        if (request.retentionDays() != null) {
            builder.retentionDays(request.retentionDays());
        }
        if (request.apiRateLimitRps() != null) {
            builder.apiRateLimitRps(request.apiRateLimitRps());
        }
        if (request.taskQueueRateLimitOps() != null) {
            builder.taskQueueRateLimitOps(request.taskQueueRateLimitOps());
        }
        if (request.historyArchival() != null) {
            builder.historyArchival(request.historyArchival());
        }
        if (request.visibilityArchival() != null) {
            builder.visibilityArchival(request.visibilityArchival());
        }
        if (request.archivalUri() != null) {
            builder.archivalUri(request.archivalUri());
        }
        return metadataStore.updateNamespace(builder.build(), existing.version());
    }

    @PostMapping("/{ns}/deprecate")
    public Namespace deprecate(@PathVariable String ns) {
        Namespace existing = namespaceLookup.require(ns);
        return metadataStore.updateNamespace(
                copyBuilder(existing, clock.instant())
                        .status(NamespaceStatus.DEPRECATED)
                        .build(),
                existing.version());
    }

    @DeleteMapping("/{ns}")
    public ResponseEntity<Void> delete(
            @PathVariable String ns,
            @RequestParam(required = false, defaultValue = "false") boolean force) {
        namespaceService.delete(ns, force);
        return ResponseEntity.noContent().build();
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
                .createdAt(existing.createdAt())
                .updatedAt(updatedAt);
    }

    private static void validateRetention(int retentionDays) {
        if (retentionDays < 1 || retentionDays > 365) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "retentionDays must be in range 1..365");
        }
    }

    public record CreateNamespaceRequest(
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

    public record UpdateNamespaceRequest(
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
