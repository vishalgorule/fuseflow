package io.fuseflow.api.auth;

import io.fuseflow.persistence.spi.model.ApiKeyRecord;
import io.fuseflow.persistence.spi.model.DashboardUser;

import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Authenticated caller: either a dashboard user (JWT) or an API key.
 */
public record AuthPrincipal(
        String subject,
        String username,
        String role,
        String scope,
        UUID apiKeyId,
        UUID apiKeyNamespaceId,
        Set<String> namespaces,
        boolean user) {

    public AuthPrincipal {
        namespaces = namespaces == null ? Set.of() : Set.copyOf(namespaces);
    }

    public static AuthPrincipal fromUser(DashboardUser user) {
        return new AuthPrincipal(
                user.userId().toString(),
                user.username(),
                user.role(),
                "",
                null,
                null,
                Set.copyOf(user.namespaces()),
                true);
    }

    public static AuthPrincipal fromKey(ApiKeyRecord key, String namespaceName) {
        Set<String> bindings;
        if ("admin".equals(key.scope())) {
            bindings = Set.of();
        } else if (namespaceName != null && !namespaceName.isBlank()) {
            bindings = Set.of(namespaceName);
        } else {
            bindings = Set.of();
        }
        return new AuthPrincipal(
                "key:" + key.keyId(),
                null,
                "",
                key.scope(),
                key.keyId(),
                key.namespaceId(),
                bindings,
                false);
    }

    public boolean isAdmin() {
        return (user && "admin".equals(role)) || (!user && "admin".equals(scope));
    }

    public boolean hasNamespaceAccess(String namespace) {
        if (namespace == null || namespace.isBlank()) {
            return false;
        }
        return isAdmin() || namespaces.contains(namespace);
    }

    public boolean canRead(String namespace) {
        if (!hasNamespaceAccess(namespace)) {
            return false;
        }
        if (isAdmin()) {
            return true;
        }
        if (user) {
            return "viewer".equals(role) || "operator".equals(role) || "admin".equals(role);
        }
        return "read".equals(scope) || "write".equals(scope);
    }

    public boolean canWrite(String namespace) {
        if (!hasNamespaceAccess(namespace)) {
            return false;
        }
        if (isAdmin()) {
            return true;
        }
        if (user) {
            return "operator".equals(role) || "admin".equals(role);
        }
        return "write".equals(scope);
    }

    public boolean canQueueRead(String namespace) {
        return canRead(namespace) || canWorker(namespace);
    }

    public boolean canWorker(String namespace) {
        if (!hasNamespaceAccess(namespace)) {
            return false;
        }
        if (isAdmin()) {
            return true;
        }
        if (user) {
            return "operator".equals(role) || "admin".equals(role);
        }
        return "worker".equals(scope);
    }

    public List<String> namespaceList() {
        return namespaces.stream().sorted().toList();
    }
}
