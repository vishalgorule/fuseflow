package io.fuseflow.persistence.archival;

/**
 * Configuration for the S3-compatible archival store.
 */
public record S3ArchivalConfig(
        String endpoint,
        String region,
        String bucket,
        String prefix,
        String accessKey,
        String secretKey,
        boolean pathStyle) {

    public S3ArchivalConfig {
        if (region == null || region.isBlank()) {
            region = "us-east-1";
        }
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("S3 archival bucket is required");
        }
        if (prefix == null) {
            prefix = "";
        }
        if (accessKey == null) {
            accessKey = "";
        }
        if (secretKey == null) {
            secretKey = "";
        }
    }
}
