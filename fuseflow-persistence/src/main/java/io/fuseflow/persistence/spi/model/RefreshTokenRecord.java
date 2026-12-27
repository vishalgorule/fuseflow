package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Refresh token record keyed by the SHA-256 hash of the opaque token.
 */
public record RefreshTokenRecord(
        String tokenHash,
        UUID userId,
        Instant issuedAt,
        Instant expiresAt,
        Instant revokedAt) {
}
