package io.fuseflow.api.auth;

import io.fuseflow.api.auth.crypto.JwtService;
import io.fuseflow.api.auth.crypto.PasswordHasher;
import io.fuseflow.api.auth.crypto.TokenHasher;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.model.ApiKeyRecord;
import io.fuseflow.persistence.spi.model.DashboardUser;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.RefreshTokenRecord;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Authenticates API keys and dashboard sessions, and manages users, keys, and refresh tokens.
 */
@Service
public class AuthService {

    public record UserView(
            UUID userId,
            String username,
            String role,
            List<String> namespaces,
            boolean disabled,
            Instant createdAt,
            Instant updatedAt) {
    }

    public record Session(
            String accessToken,
            String refreshToken,
            long expiresInSeconds,
            UserView user) {
    }

    public record CreatedApiKey(
            UUID keyId,
            String apiKey,
            String namespace,
            String scope,
            Instant createdAt) {
    }

    public record ApiKeyView(
            UUID keyId,
            String namespace,
            String scope,
            Instant createdAt,
            Instant revokedAt,
            Instant lastUsedAt) {
    }

    public record MeView(
            String subject,
            String username,
            String role,
            String scope,
            List<String> namespaces,
            boolean user) {
    }

    private static final Set<String> ROLES = Set.of("viewer", "operator", "admin");
    private static final Set<String> SCOPES = Set.of("read", "write", "worker", "admin");

    private final MetadataStore metadataStore;
    private final PasswordHasher passwordHasher;
    private final JwtService jwtService;
    private final ApiRateLimiter rateLimiter;
    private final Clock clock;
    private final Duration refreshTtl;
    private final int apiKeyRateLimitRps;
    private final int loginMaxAttempts;
    private final long loginWindowMillis;
    private final boolean authEnabled;

    public AuthService(
            MetadataStore metadataStore,
            PasswordHasher passwordHasher,
            JwtService jwtService,
            ApiRateLimiter rateLimiter,
            Clock clock,
            @Value("${fuseflow.auth.refresh-ttl:30d}") Duration refreshTtl,
            @Value("${fuseflow.auth.api-key-rate-limit-rps:200}") int apiKeyRateLimitRps,
            @Value("${fuseflow.auth.login-max-attempts:10}") int loginMaxAttempts,
            @Value("${fuseflow.auth.login-window:60s}") Duration loginWindow,
            @Value("${fuseflow.auth.enabled:true}") boolean authEnabled) {
        this.metadataStore = metadataStore;
        this.passwordHasher = passwordHasher;
        this.jwtService = jwtService;
        this.rateLimiter = rateLimiter;
        this.clock = clock;
        this.refreshTtl = refreshTtl;
        this.apiKeyRateLimitRps = apiKeyRateLimitRps;
        this.loginMaxAttempts = loginMaxAttempts;
        this.loginWindowMillis = Math.max(1000, loginWindow.toMillis());
        this.authEnabled = authEnabled;
    }

    public AuthPrincipal authenticateBearer(String token) {
        if (token == null || token.isBlank()) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Missing bearer token");
        }
        String value = token.trim();
        if (value.startsWith("Bearer ")) {
            value = value.substring(7).trim();
        }
        AuthPrincipal principal;
        if (value.startsWith("fsk_")) {
            ApiKeyRecord key = metadataStore.getApiKeyByHash(TokenHasher.sha256Hex(value));
            if (key == null || key.revokedAt() != null) {
                throw new HistoryException(Code.UNAUTHENTICATED, "Invalid API key");
            }
            String namespaceName = null;
            if (key.namespaceId() != null) {
                Namespace namespace = metadataStore.getNamespace(key.namespaceId());
                if (namespace == null) {
                    throw new HistoryException(Code.PERMISSION_DENIED, "API key namespace is gone");
                }
                namespaceName = namespace.name();
            }
            principal = AuthPrincipal.fromKey(key, namespaceName);
        } else {
            JwtService.Claims claims = jwtService.verify(value);
            DashboardUser user;
            try {
                user = metadataStore.getUserById(UUID.fromString(claims.userId()));
            } catch (IllegalArgumentException e) {
                throw new HistoryException(Code.UNAUTHENTICATED, "Invalid session token");
            }
            if (user == null || user.disabled()) {
                throw new HistoryException(Code.UNAUTHENTICATED, "User is disabled or missing");
            }
            principal = AuthPrincipal.fromUser(user);
        }
        enforceKeyLimit(principal);
        return principal;
    }

    public Session login(String username, String password) {
        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            throw new HistoryException(
                    Code.UNAUTHENTICATED, "Invalid username or password");
        }
        long retry =
                rateLimiter.retryAfterSeconds(
                        "login:" + username.trim(),
                        loginMaxAttempts,
                        loginWindowMillis);
        if (retry > 0) {
            throw new HistoryException(
                    Code.RESOURCE_EXHAUSTED,
                    "Too many login attempts; retry after " + retry + "s");
        }
        DashboardUser user = metadataStore.getUserByUsername(username.trim());
        if (user == null
                || user.disabled()
                || !passwordHasher.verify(password, user.passwordHash())) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Invalid username or password");
        }
        return issueSession(user);
    }

    public Session refresh(String refreshToken) {
        if (refreshToken == null || refreshToken.isBlank()) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Refresh token is required");
        }
        String hash = TokenHasher.sha256Hex(refreshToken.trim());
        RefreshTokenRecord record = metadataStore.getRefreshToken(hash);
        Instant now = clock.instant();
        if (record == null
                || record.revokedAt() != null
                || !record.expiresAt().isAfter(now)) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Invalid refresh token");
        }
        DashboardUser user = metadataStore.getUserById(record.userId());
        if (user == null || user.disabled()) {
            throw new HistoryException(Code.UNAUTHENTICATED, "User is disabled or missing");
        }
        metadataStore.revokeRefreshToken(hash, now);
        return issueSession(user);
    }

    public void logout(AuthPrincipal principal, String refreshToken) {
        if (refreshToken == null || refreshToken.isBlank()) {
            return;
        }
        String hash = TokenHasher.sha256Hex(refreshToken.trim());
        RefreshTokenRecord record = metadataStore.getRefreshToken(hash);
        if (record == null) {
            return;
        }
        if (principal != null) {
            if (principal.isAdmin()) {
                // Admins may revoke any refresh token.
            } else if (principal.user()
                    && principal.subject().equals(record.userId().toString())) {
                // Own session.
            } else {
                throw new HistoryException(Code.PERMISSION_DENIED, "Cannot revoke another user session");
            }
        }
        metadataStore.revokeRefreshToken(hash, clock.instant());
    }

    public UserView createUser(
            String username, String password, String role, List<String> namespaces) {
        String name = requireUsername(username);
        String normalizedRole = requireRole(role);
        Instant now = clock.instant();
        DashboardUser user =
                new DashboardUser(
                        UUID.randomUUID(),
                        name,
                        passwordHasher.hash(password),
                        normalizedRole,
                        normalizeNamespaces(namespaces),
                        false,
                        now,
                        now);
        try {
            metadataStore.createUser(user);
        } catch (StoreException.AlreadyExists e) {
            throw new HistoryException(Code.ALREADY_EXISTS, "User already exists: " + name);
        }
        return view(user);
    }

    public List<UserView> listUsers() {
        return metadataStore.listUsers().stream().map(AuthService::view).toList();
    }

    public UserView updateUser(
            String username,
            String password,
            String role,
            List<String> namespaces,
            Boolean disabled) {
        DashboardUser existing = metadataStore.getUserByUsername(username);
        if (existing == null) {
            throw new HistoryException(Code.NOT_FOUND, "User not found: " + username);
        }
        String newRole = role == null ? existing.role() : requireRole(role);
        String newHash =
                password == null || password.isBlank()
                        ? existing.passwordHash()
                        : passwordHasher.hash(password);
        List<String> newNamespaces =
                namespaces == null ? existing.namespaces() : normalizeNamespaces(namespaces);
        boolean newDisabled = disabled == null ? existing.disabled() : disabled;
        DashboardUser updated =
                new DashboardUser(
                        existing.userId(),
                        existing.username(),
                        newHash,
                        newRole,
                        newNamespaces,
                        newDisabled,
                        existing.createdAt(),
                        clock.instant());
        metadataStore.updateUser(updated);
        return view(updated);
    }

    public UserView disableUser(String username) {
        DashboardUser existing = metadataStore.getUserByUsername(username);
        if (existing == null) {
            throw new HistoryException(Code.NOT_FOUND, "User not found: " + username);
        }
        return updateUser(username, null, null, null, true);
    }

    public CreatedApiKey createApiKey(String namespaceName, String scope) {
        String normalizedScope = requireScope(scope);
        Namespace namespace = null;
        if (!"admin".equals(normalizedScope)) {
            if (namespaceName == null || namespaceName.isBlank()) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "namespace is required for scope " + normalizedScope);
            }
            namespace = metadataStore.getNamespaceByName(namespaceName.trim());
            if (namespace == null) {
                throw new HistoryException(
                        Code.NOT_FOUND, "Namespace not found: " + namespaceName);
            }
        }
        String raw = TokenHasher.randomToken("fsk_");
        Instant now = clock.instant();
        ApiKeyRecord record =
                new ApiKeyRecord(
                        UUID.randomUUID(),
                        TokenHasher.sha256Hex(raw),
                        namespace == null ? null : namespace.namespaceId(),
                        normalizedScope,
                        now,
                        null,
                        null);
        metadataStore.createApiKey(record);
        return new CreatedApiKey(
                record.keyId(),
                raw,
                namespace == null ? null : namespace.name(),
                normalizedScope,
                now);
    }

    public List<ApiKeyView> listApiKeys() {
        return metadataStore.listApiKeys().stream().map(this::keyView).toList();
    }

    public void revokeApiKey(UUID keyId) {
        try {
            metadataStore.revokeApiKey(keyId, clock.instant());
        } catch (StoreException.NotFound e) {
            throw new HistoryException(Code.NOT_FOUND, "API key not found: " + keyId);
        }
    }

    public MeView me(AuthPrincipal principal) {
        if (principal == null) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Authentication required");
        }
        List<String> namespaces;
        if (principal.isAdmin()) {
            namespaces = metadataStore.listNamespaces().stream().map(Namespace::name).sorted().toList();
        } else {
            namespaces = principal.namespaceList();
        }
        return new MeView(
                principal.subject(),
                principal.username(),
                principal.role(),
                principal.scope(),
                namespaces,
                principal.user());
    }

    public void ensureBootstrapAdmin(String username, String password) {
        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            return;
        }
        if (metadataStore.getUserByUsername(username.trim()) != null) {
            return;
        }
        try {
            createUser(username, password, "admin", List.of());
        } catch (HistoryException e) {
            // Concurrent replicas may create the bootstrap admin at the same time.
            if (e.code() != Code.ALREADY_EXISTS) {
                throw e;
            }
        }
    }

    public void ensureBootstrapApiKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            return;
        }
        String key = rawKey.trim();
        if (!key.startsWith("fsk_")) {
            throw new IllegalStateException("Bootstrap internal API key must start with fsk_");
        }
        String hash = TokenHasher.sha256Hex(key);
        if (metadataStore.getApiKeyByHash(hash) != null) {
            return;
        }
        try {
            Instant now = clock.instant();
            metadataStore.createApiKey(
                    new ApiKeyRecord(
                            UUID.randomUUID(), hash, null, "admin", now, null, null));
        } catch (StoreException.AlreadyExists ignored) {
            // Concurrent replicas may create the bootstrap key at the same time.
        }
    }

    public boolean authEnabled() {
        return authEnabled;
    }

    private Session issueSession(DashboardUser user) {
        String access = jwtService.issue(user);
        String rawRefresh = TokenHasher.randomToken("fsr_");
        Instant now = clock.instant();
        metadataStore.createRefreshToken(
                new RefreshTokenRecord(
                        TokenHasher.sha256Hex(rawRefresh),
                        user.userId(),
                        now,
                        now.plus(refreshTtl),
                        null));
        return new Session(
                access, rawRefresh, jwtService.sessionTtl().toSeconds(), view(user));
    }

    private void enforceKeyLimit(AuthPrincipal principal) {
        String key = principal.user() ? "user:" + principal.subject() : "key:" + principal.subject();
        long retry =
                rateLimiter.retryAfterSeconds(
                        key, apiKeyRateLimitRps, 1000);
        if (retry > 0) {
            throw new HistoryException(
                    Code.RESOURCE_EXHAUSTED,
                    "API rate limit exceeded; retry after " + retry + "s");
        }
    }

    private ApiKeyView keyView(ApiKeyRecord record) {
        String namespaceName = null;
        if (record.namespaceId() != null) {
            Namespace namespace = metadataStore.getNamespace(record.namespaceId());
            namespaceName = namespace == null ? record.namespaceId().toString() : namespace.name();
        }
        return new ApiKeyView(
                record.keyId(),
                namespaceName,
                record.scope(),
                record.createdAt(),
                record.revokedAt(),
                record.lastUsedAt());
    }

    private static String requireUsername(String username) {
        if (username == null || username.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "username is required");
        }
        return username.trim();
    }

    private static String requireRole(String role) {
        if (role == null || !ROLES.contains(role)) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "role must be viewer, operator, or admin");
        }
        return role;
    }

    private static String requireScope(String scope) {
        if (scope == null || !SCOPES.contains(scope)) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "scope must be read, write, worker, or admin");
        }
        return scope;
    }

    private static List<String> normalizeNamespaces(List<String> namespaces) {
        if (namespaces == null) {
            return List.of();
        }
        return namespaces.stream()
                .filter(value -> value != null && !value.isBlank())
                .map(String::trim)
                .distinct()
                .sorted()
                .toList();
    }

    private static UserView view(DashboardUser user) {
        return new UserView(
                user.userId(),
                user.username(),
                user.role(),
                user.namespaces(),
                user.disabled(),
                user.createdAt(),
                user.updatedAt());
    }
}
