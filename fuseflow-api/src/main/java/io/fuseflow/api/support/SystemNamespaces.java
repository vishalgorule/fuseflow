package io.fuseflow.api.support;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

/**
 * The reserved system namespace that hosts platform workflows and schedules.
 */
public final class SystemNamespaces {

    public static final String SYSTEM_NAMESPACE = "fuseflow-system";
    public static final String SYSTEM_TASK_QUEUE = "fuseflow-system";
    public static final String INTERNAL_WORKER_IDENTITY_PREFIX = "fuseflow-internal-worker";

    private SystemNamespaces() {
    }

    public static synchronized Namespace ensure(MetadataStore metadataStore, Clock clock) {
        Namespace existing = metadataStore.getNamespaceByName(SYSTEM_NAMESPACE);
        if (existing != null) {
            return existing;
        }
        Instant now = clock.instant();
        Namespace namespace =
                Namespace.builder()
                        .namespaceId(UUID.randomUUID())
                        .name(SYSTEM_NAMESPACE)
                        .status(Namespace.NamespaceStatus.REGISTERED)
                        .description("FuseFlow system workflows")
                        .retentionDays(30)
                        .version(0)
                        .createdAt(now)
                        .updatedAt(now)
                        .build();
        try {
            return metadataStore.createNamespace(namespace);
        } catch (RuntimeException e) {
            Namespace raced = metadataStore.getNamespaceByName(SYSTEM_NAMESPACE);
            if (raced != null) {
                return raced;
            }
            throw e;
        }
    }

    public static boolean isSystemNamespace(Namespace namespace) {
        return namespace != null && SYSTEM_NAMESPACE.equals(namespace.name());
    }

    public static boolean isInternalWorkerIdentity(String identity) {
        return identity != null && identity.startsWith(INTERNAL_WORKER_IDENTITY_PREFIX);
    }

    public static void requireStartAllowed(Namespace namespace, String identity) {
        if (isSystemNamespace(namespace) && !isInternalWorkerIdentity(identity)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED,
                    "Starts in fuseflow-system are reserved for fuseflow-internal-worker");
        }
    }
}
