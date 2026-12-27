package io.fuseflow.persistence.archival;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;

import io.fuseflow.persistence.spi.ArchivalException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class S3ArchivalStoreTest {

    private HttpServer server;

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void putAndGetUseSigV4AndArchivePath() throws Exception {
        Map<String, byte[]> objects = new ConcurrentHashMap<>();
        AtomicReference<String> authorization = new AtomicReference<>();
        AtomicInteger failures = new AtomicInteger();
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    String key = exchange.getRequestURI().getPath();
                    authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
                    if (failures.get() > 0) {
                        exchange.sendResponseHeaders(503, 0);
                        exchange.close();
                        return;
                    }
                    if ("PUT".equals(exchange.getRequestMethod())) {
                        byte[] body = exchange.getRequestBody().readAllBytes();
                        objects.put(key, body);
                        exchange.sendResponseHeaders(200, -1);
                    } else if ("GET".equals(exchange.getRequestMethod())) {
                        byte[] body = objects.get(key);
                        if (body == null) {
                            exchange.sendResponseHeaders(404, -1);
                        } else {
                            exchange.sendResponseHeaders(200, body.length);
                            try (OutputStream out = exchange.getResponseBody()) {
                                out.write(body);
                            }
                        }
                    } else {
                        exchange.sendResponseHeaders(405, -1);
                    }
                    exchange.close();
                });
        server.start();
        S3ArchivalStore store =
                new S3ArchivalStore(
                        new S3ArchivalConfig(
                                "http://localhost:" + server.getAddress().getPort(),
                                "us-east-1",
                                "archive-bucket",
                                "fuseflow",
                                "key",
                                "secret",
                                true));
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        byte[] content = "{\"eventId\":1}\n".getBytes(StandardCharsets.UTF_8);
        String uri =
                store.archiveHistory(
                        namespaceId, "orders", null, "order-1", runId, content);
        assertEquals(
                "s3://archive-bucket/fuseflow/orders/order-1/" + runId + "/history.jsonl", uri);
        assertNotNull(authorization.get());
        assertTrue(authorization.get().startsWith("AWS4-HMAC-SHA256 Credential=key/"));

        Optional<byte[]> loaded = store.getArchivedHistory(uri);
        assertTrue(loaded.isPresent());
        assertArrayEquals(content, loaded.get());

        failures.set(1);
        assertThrows(
                ArchivalException.class,
                () -> store.archiveHistory(
                        namespaceId, "orders", null, "order-2", runId, content));
    }

    @Test
    void namespaceArchivalUriOverridesDefaultBucketAndPrefix() throws Exception {
        Map<String, byte[]> objects = new ConcurrentHashMap<>();
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    if ("PUT".equals(exchange.getRequestMethod())) {
                        objects.put(
                                exchange.getRequestURI().getPath(),
                                exchange.getRequestBody().readAllBytes());
                        exchange.sendResponseHeaders(200, -1);
                    } else {
                        exchange.sendResponseHeaders(405, -1);
                    }
                    exchange.close();
                });
        server.start();
        S3ArchivalStore store =
                new S3ArchivalStore(
                        new S3ArchivalConfig(
                                "http://localhost:" + server.getAddress().getPort(),
                                "us-east-1",
                                "",
                                "",
                                "key",
                                "secret",
                                true));
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        String uri =
                store.archiveHistory(
                        namespaceId,
                        "orders",
                        "s3://tenant-bucket/tenant-prefix",
                        "order-1",
                        runId,
                        "{}\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(
                "s3://tenant-bucket/tenant-prefix/orders/order-1/"
                        + runId
                        + "/history.jsonl",
                uri);
        assertTrue(
                objects.containsKey(
                        "/tenant-bucket/tenant-prefix/orders/order-1/"
                                + runId
                                + "/history.jsonl"));
    }

    @Test
    void missingArchiveTargetFailsClosed() {
        S3ArchivalStore store =
                new S3ArchivalStore(
                        new S3ArchivalConfig("", "us-east-1", "", "", "", "", true));
        assertThrows(
                ArchivalException.class,
                () -> store.archiveHistory(
                        UUID.randomUUID(),
                        "orders",
                        null,
                        "order-1",
                        UUID.randomUUID(),
                        "{}".getBytes(StandardCharsets.UTF_8)));
    }
}
