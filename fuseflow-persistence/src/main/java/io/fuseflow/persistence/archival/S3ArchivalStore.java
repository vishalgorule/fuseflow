package io.fuseflow.persistence.archival;

import io.fuseflow.persistence.spi.ArchivalException;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.model.VisibilityRecord;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/**
 * S3-compatible archival adapter. Uses plain HTTP with AWS Signature Version 4 so it works with
 * S3 and S3-compatible object stores (for example MinIO) without an SDK dependency.
 */
public final class S3ArchivalStore implements ArchivalStore {

    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

    private final S3ArchivalConfig config;
    private final Clock clock;
    private final HttpClient http;

    public S3ArchivalStore(S3ArchivalConfig config) {
        this(config, Clock.systemUTC());
    }

    public S3ArchivalStore(S3ArchivalConfig config, Clock clock) {
        this.config = config;
        this.clock = clock;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @Override
    public String archiveHistory(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            byte[] historyJsonl) {
        ArchiveTarget target = target(archivalUri);
        String key = key(target.prefix(), namespaceName, workflowId, runId, "history.jsonl");
        put(target.bucket(), key, historyJsonl == null ? new byte[0] : historyJsonl);
        return "s3://" + target.bucket() + "/" + key;
    }

    @Override
    public String archiveVisibility(
            UUID namespaceId,
            String namespaceName,
            String archivalUri,
            String workflowId,
            UUID runId,
            VisibilityRecord record) {
        ArchiveTarget target = target(archivalUri);
        String key = key(target.prefix(), namespaceName, workflowId, runId, "visibility.json");
        put(target.bucket(), key, visibilityJson(record).getBytes(StandardCharsets.UTF_8));
        return "s3://" + target.bucket() + "/" + key;
    }

    @Override
    public Optional<byte[]> getArchivedHistory(String objectUri) {
        ArchiveTarget target = parseUri(objectUri);
        String key = target.prefix();
        URI uri = objectUri(target.bucket(), key);
        try {
            HttpRequest request =
                    signedRequest("GET", uri, key, new byte[0])
                            .GET()
                            .build();
            HttpResponse<byte[]> response =
                    http.send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() == 404) {
                return Optional.empty();
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new ArchivalException(
                        "Archive GET failed with status " + response.statusCode());
            }
            return Optional.of(response.body());
        } catch (ArchivalException e) {
            throw e;
        } catch (Exception e) {
            throw new ArchivalException("Archive GET failed: " + e.getMessage(), e);
        }
    }

    private void put(String bucket, String key, byte[] body) {
        URI uri = objectUri(bucket, key);
        try {
            HttpRequest request =
                    signedRequest("PUT", uri, key, body)
                            .PUT(HttpRequest.BodyPublishers.ofByteArray(body))
                            .build();
            HttpResponse<byte[]> response =
                    http.send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new ArchivalException(
                        "Archive PUT failed for "
                                + key
                                + " with status "
                                + response.statusCode()
                                + ": "
                                + new String(response.body(), StandardCharsets.UTF_8));
            }
        } catch (ArchivalException e) {
            throw e;
        } catch (Exception e) {
            throw new ArchivalException("Archive PUT failed for " + key + ": " + e.getMessage(), e);
        }
    }

    private ArchiveTarget target(String archivalUri) {
        if (archivalUri != null && !archivalUri.isBlank()) {
            return parseUri(archivalUri.trim());
        }
        if (config.bucket() == null || config.bucket().isBlank()) {
            throw new ArchivalException(
                    "Archival bucket is not configured and namespace has no archivalUri");
        }
        return new ArchiveTarget(config.bucket().trim(), trimSlashes(config.prefix()));
    }

    private static ArchiveTarget parseUri(String uriValue) {
        if (uriValue == null || uriValue.isBlank()) {
            throw new ArchivalException("Archival URI is required");
        }
        URI uri;
        try {
            uri = URI.create(uriValue.trim());
        } catch (IllegalArgumentException e) {
            throw new ArchivalException("Invalid archival URI: " + uriValue, e);
        }
        if (!"s3".equalsIgnoreCase(uri.getScheme())
                || uri.getHost() == null
                || uri.getHost().isBlank()
                || uri.getQuery() != null
                || uri.getFragment() != null) {
            throw new ArchivalException(
                    "Archival URI must match s3://<bucket>[/<prefix>]: " + uriValue);
        }
        String path = uri.getPath() == null ? "" : trimSlashes(uri.getPath());
        return new ArchiveTarget(uri.getHost(), path);
    }

    private static String key(
            String prefix, String namespaceName, String workflowId, UUID runId, String file) {
        StringBuilder key = new StringBuilder();
        if (prefix != null && !prefix.isBlank()) {
            key.append(trimSlashes(prefix)).append('/');
        }
        key.append(namespaceName)
                .append('/')
                .append(workflowId)
                .append('/')
                .append(runId)
                .append('/')
                .append(file);
        return key.toString();
    }

    private URI objectUri(String bucket, String key) {
        String encodedKey = encodeKey(key);
        String endpoint = config.endpoint();
        if (endpoint != null && !endpoint.isBlank()) {
            String base = endpoint.endsWith("/") ? endpoint.substring(0, endpoint.length() - 1) : endpoint;
            if (config.pathStyle()) {
                return URI.create(base + "/" + encodeSegment(bucket) + "/" + encodedKey);
            }
            URI parsed = URI.create(base);
            String host = bucket + "." + parsed.getHost();
            String port = parsed.getPort() < 0 ? "" : ":" + parsed.getPort();
            return URI.create(parsed.getScheme() + "://" + host + port + "/" + encodedKey);
        }
        return URI.create(
                "https://"
                        + bucket
                        + ".s3."
                        + config.region()
                        + ".amazonaws.com/"
                        + encodedKey);
    }

    private HttpRequest.Builder signedRequest(String method, URI uri, String key, byte[] body) {
        String host = uri.getHost() + (uri.getPort() < 0 ? "" : ":" + uri.getPort());
        String payloadHash = hex(sha256(body));
        String amzDate = AMZ_DATE.format(clock.instant());
        String date = DATE.format(clock.instant());
        HttpRequest.Builder builder =
                HttpRequest.newBuilder(uri)
                        .timeout(Duration.ofSeconds(30))
                        .header("x-amz-content-sha256", payloadHash)
                        .header("x-amz-date", amzDate);
        if (config.accessKey().isBlank() || config.secretKey().isBlank()) {
            return builder;
        }
        String canonicalHeaders =
                "host:" + host + "\n"
                        + "x-amz-content-sha256:" + payloadHash + "\n"
                        + "x-amz-date:" + amzDate + "\n";
        String signedHeaders = "host;x-amz-content-sha256;x-amz-date";
        String canonicalRequest =
                method
                        + "\n"
                        + uri.getRawPath()
                        + "\n"
                        + "\n"
                        + canonicalHeaders
                        + "\n"
                        + signedHeaders
                        + "\n"
                        + payloadHash;
        String scope = date + "/" + config.region() + "/s3/aws4_request";
        String stringToSign =
                "AWS4-HMAC-SHA256\n"
                        + amzDate
                        + "\n"
                        + scope
                        + "\n"
                        + hex(sha256(canonicalRequest.getBytes(StandardCharsets.UTF_8)));
        byte[] signingKey = signingKey(date);
        String signature = hex(hmac(signingKey, stringToSign));
        String authorization =
                "AWS4-HMAC-SHA256 Credential="
                        + config.accessKey()
                        + "/"
                        + scope
                        + ", SignedHeaders="
                        + signedHeaders
                        + ", Signature="
                        + signature;
        return builder.header("Authorization", authorization);
    }

    private byte[] signingKey(String date) {
        byte[] kDate = hmac(("AWS4" + config.secretKey()).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmac(kDate, config.region());
        byte[] kService = hmac(kRegion, "s3");
        return hmac(kService, "aws4_request");
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("HMAC failure", e);
        }
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 failure", e);
        }
    }

    private static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    private static String encodeKey(String key) {
        StringBuilder encoded = new StringBuilder();
        String[] parts = key.split("/", -1);
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                encoded.append('/');
            }
            encoded.append(encodeSegment(parts[i]));
        }
        return encoded.toString();
    }

    private static String encodeSegment(String segment) {
        return URLEncoder.encode(segment, StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("%7E", "~");
    }

    private static String trimSlashes(String value) {
        String result = value == null ? "" : value;
        while (result.startsWith("/")) {
            result = result.substring(1);
        }
        while (result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    private static String visibilityJson(VisibilityRecord record) {
        StringBuilder json = new StringBuilder();
        json.append('{');
        appendField(json, "namespaceId", record.namespaceId() == null ? null : record.namespaceId().toString());
        appendField(json, "workflowId", record.workflowId());
        appendField(json, "runId", record.runId() == null ? null : record.runId().toString());
        appendField(json, "workflowType", record.workflowType());
        appendField(json, "taskQueue", record.taskQueue());
        appendField(json, "status", record.status() == null ? null : record.status().name());
        appendField(json, "startTime", record.startTime() == null ? null : record.startTime().toString());
        appendField(json, "closeTime", record.closeTime() == null ? null : record.closeTime().toString());
        appendField(
                json,
                "executionTime",
                record.executionTime() == null ? null : record.executionTime().toString());
        json.append(",\"historyLength\":").append(record.historyLength());
        appendField(json, "memoJson", record.memoJson());
        appendField(json, "parentWorkflowId", record.parentWorkflowId());
        appendField(json, "rootWorkflowId", record.rootWorkflowId());
        appendField(json, "updateTime", record.updateTime() == null ? null : record.updateTime().toString());
        json.append('}');
        return json.toString();
    }

    private static void appendField(StringBuilder json, String name, String value) {
        if (json.length() > 1) {
            json.append(',');
        }
        json.append('"').append(name).append("\":");
        if (value == null) {
            json.append("null");
        } else {
            json.append('"').append(escape(value)).append('"');
        }
    }

    private static String escape(String value) {
        StringBuilder out = new StringBuilder(value.length() + 4);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }

    private record ArchiveTarget(String bucket, String prefix) {
    }
}
