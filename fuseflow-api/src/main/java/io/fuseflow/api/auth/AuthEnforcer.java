package io.fuseflow.api.auth;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Applies namespace, role, and scope checks plus per-namespace request rate limits.
 */
@Service
public class AuthEnforcer {

    private final ApiRateLimiter rateLimiter;
    private final MetadataStore metadataStore;
    private final boolean authEnabled;

    public AuthEnforcer(
            ApiRateLimiter rateLimiter,
            MetadataStore metadataStore,
            @Value("${fuseflow.auth.enabled:true}") boolean authEnabled) {
        this.rateLimiter = rateLimiter;
        this.metadataStore = metadataStore;
        this.authEnabled = authEnabled;
    }

    public boolean enabled() {
        return authEnabled;
    }

    public AuthPrincipal requireAuthenticated() {
        if (!authEnabled) {
            return AuthContext.current();
        }
        AuthPrincipal principal = AuthContext.current();
        if (principal == null) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Authentication required");
        }
        return principal;
    }

    public AuthPrincipal requireAdmin() {
        if (!authEnabled) {
            return null;
        }
        AuthPrincipal principal = requireAuthenticated();
        if (!principal.isAdmin()) {
            throw new HistoryException(Code.PERMISSION_DENIED, "Admin permission required");
        }
        return principal;
    }

    public AuthPrincipal requireRead(String namespace) {
        if (!authEnabled) {
            return null;
        }
        AuthPrincipal principal = requireAuthenticated();
        if (!principal.canRead(namespace)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED, "Read permission denied for namespace: " + namespace);
        }
        enforceNamespaceLimit(namespace);
        return principal;
    }

    public AuthPrincipal requireWrite(String namespace) {
        if (!authEnabled) {
            return null;
        }
        AuthPrincipal principal = requireAuthenticated();
        if (!principal.canWrite(namespace)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED, "Write permission denied for namespace: " + namespace);
        }
        enforceNamespaceLimit(namespace);
        return principal;
    }

    public AuthPrincipal requireQueueRead(String namespace) {
        if (!authEnabled) {
            return null;
        }
        AuthPrincipal principal = requireAuthenticated();
        if (!principal.canQueueRead(namespace)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED,
                    "Task queue read permission denied for namespace: " + namespace);
        }
        enforceNamespaceLimit(namespace);
        return principal;
    }

    public AuthPrincipal requireWorker(String namespace) {
        if (!authEnabled) {
            return null;
        }
        AuthPrincipal principal = requireAuthenticated();
        if (!principal.canWorker(namespace)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED, "Worker permission denied for namespace: " + namespace);
        }
        enforceNamespaceLimit(namespace);
        return principal;
    }

    private void enforceNamespaceLimit(String namespace) {
        if (namespace == null || namespace.isBlank()) {
            return;
        }
        Namespace metadata = metadataStore.getNamespaceByName(namespace);
        if (metadata == null || metadata.apiRateLimitRps() <= 0) {
            return;
        }
        long retry =
                rateLimiter.retryAfterSeconds(
                        "namespace:" + namespace,
                        metadata.apiRateLimitRps(),
                        1000);
        if (retry > 0) {
            throw new HistoryException(
                    Code.RESOURCE_EXHAUSTED,
                    "Namespace rate limit exceeded; retry after " + retry + "s");
        }
    }
}
