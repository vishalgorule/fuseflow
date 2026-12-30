package io.fuseflow.api.auth.crypto;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.model.DashboardUser;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Minimal HS256 JWT issuer and verifier for dashboard sessions.
 */
public final class JwtService {

    public record Claims(
            String userId, String username, String role, List<String> namespaces, Instant expiresAt) {
    }

    private static final String HEADER = base64Url("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));

    private final byte[] secret;
    private final Duration sessionTtl;
    private final Clock clock;

    public JwtService(String secret, Duration sessionTtl, Clock clock) {
        if (secret == null || secret.getBytes(StandardCharsets.UTF_8).length < 16) {
            throw new IllegalArgumentException("JWT secret must be at least 16 bytes");
        }
        this.secret = secret.getBytes(StandardCharsets.UTF_8);
        this.sessionTtl = sessionTtl;
        this.clock = clock;
    }

    public String issue(DashboardUser user) {
        Instant now = clock.instant();
        Instant expiresAt = now.plus(sessionTtl);
        Map<String, Object> claims = new LinkedHashMap<>();
        claims.put("sub", user.userId().toString());
        claims.put("jti", java.util.UUID.randomUUID().toString());
        claims.put("username", user.username());
        claims.put("role", user.role());
        claims.put("namespaces", user.namespaces());
        claims.put("iat", now.getEpochSecond());
        claims.put("exp", expiresAt.getEpochSecond());
        String payload = base64Url(Json.write(claims).getBytes(StandardCharsets.UTF_8));
        String signingInput = HEADER + "." + payload;
        String signature = base64Url(hmac(signingInput));
        return signingInput + "." + signature;
    }

    public Claims verify(String token) {
        if (token == null || token.isBlank()) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Missing session token");
        }
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Invalid session token");
        }
        String signingInput = parts[0] + "." + parts[1];
        try {
            byte[] expected = hmac(signingInput);
            byte[] actual = Base64.getUrlDecoder().decode(parts[2]);
            if (!MessageDigest.isEqual(expected, actual)) {
                throw new HistoryException(Code.UNAUTHENTICATED, "Invalid session token");
            }
            Map<String, Object> header =
                    Json.readMap(new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8));
            if (!"HS256".equals(Json.string(header, "alg"))) {
                throw new HistoryException(Code.UNAUTHENTICATED, "Invalid session token");
            }
            Map<String, Object> payload =
                    Json.readMap(new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8));
            long exp = Json.longValue(payload, "exp", 0);
            if (exp <= clock.instant().getEpochSecond()) {
                throw new HistoryException(Code.UNAUTHENTICATED, "Session token expired");
            }
            String userId = Json.requiredString(payload, "sub");
            String username = Json.requiredString(payload, "username");
            String role = Json.requiredString(payload, "role");
            List<String> namespaces = List.of();
            Object raw = payload.get("namespaces");
            if (raw instanceof List<?> list) {
                namespaces =
                        list.stream()
                                .filter(String.class::isInstance)
                                .map(String.class::cast)
                                .toList();
            }
            return new Claims(userId, username, role, namespaces, Instant.ofEpochSecond(exp));
        } catch (HistoryException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Invalid session token");
        }
    }

    public Duration sessionTtl() {
        return sessionTtl;
    }

    private byte[] hmac(String value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("HMAC failure", e);
        }
    }

    private static String base64Url(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
