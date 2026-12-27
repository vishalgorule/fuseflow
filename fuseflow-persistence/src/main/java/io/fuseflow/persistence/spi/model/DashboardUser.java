package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Dashboard user account. Passwords are stored only as an Argon2id hash.
 */
public record DashboardUser(
        UUID userId,
        String username,
        String passwordHash,
        String role,
        List<String> namespaces,
        boolean disabled,
        Instant createdAt,
        Instant updatedAt) {

    public DashboardUser {
        namespaces = namespaces == null ? List.of() : List.copyOf(namespaces);
    }
}
