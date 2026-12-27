package io.fuseflow.persistence.spi.model;

import java.time.Instant;
import java.util.UUID;

/**
 * API key metadata. Only the SHA-256 hash of the key is stored.
 */
public record ApiKeyRecord(
        UUID keyId,
        String keyHash,
        UUID namespaceId,
        String scope,
        Instant createdAt,
        Instant revokedAt,
        Instant lastUsedAt) {
}
