package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.api.auth.ApiRateLimiter;
import io.fuseflow.api.v1.DescribeTaskQueueRequest;
import io.fuseflow.api.v1.DescribeTaskQueueResponse;
import io.fuseflow.api.v1.PollWorkflowTaskQueueRequest;
import io.fuseflow.api.v1.WorkflowServiceGrpc;
import io.fuseflow.api.v1.WorkflowServiceGrpc.WorkflowServiceBlockingStub;
import io.fuseflow.contracts.json.Json;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.MetadataUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * M6 auth coverage: login, refresh, logout, roles, scopes, namespace binding, key revocation,
 * gRPC bearer auth, request/payload limits, and per-key/per-namespace rate limiting.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m6-auth-test",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m6-auth-test-history",
                "fuseflow.matching.inprocess-name=fuseflow-m6-auth-test-matching",
                "fuseflow.history.node-id=m6-auth-test-node",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.matching.node-id=m6-auth-test-matching",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms",
                "fuseflow.matching.default-partition-count=4",
                "fuseflow.api.poll-timeout=200ms",
                "fuseflow.auth.enabled=true",
                "fuseflow.auth.jwt-secret=m6-auth-test-jwt-secret-at-least-32-bytes",
                "fuseflow.auth.bootstrap-admin-username=admin",
                "fuseflow.auth.bootstrap-admin-password=admin-pass",
                "fuseflow.auth.api-key-rate-limit-rps=50",
                "fuseflow.auth.login-max-attempts=10"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M6AuthFlowTest {

    private static final String IN_PROCESS_NAME = "fuseflow-m6-auth-test";

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

    @TestConfiguration
    static class FixedRateLimiterConfiguration {
        @Bean
        @Primary
        ApiRateLimiter rateLimiter() {
            // Keep each rate-limit window fixed so the test does not depend on request timing.
            return new ApiRateLimiter(
                    Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC));
        }
    }

    private final HttpClient http = HttpClient.newHttpClient();
    private ManagedChannel channel;
    private WorkflowServiceBlockingStub stub;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("fuseflow.migrate-on-start", () -> "true");
        registry.add("fuseflow.shard-count", () -> "256");
    }

    @BeforeEach
    void setUp() throws Exception {
        channel = InProcessChannelBuilder.forName(IN_PROCESS_NAME).directExecutor().build();
        stub = WorkflowServiceGrpc.newBlockingStub(channel);
        String admin = login("admin", "admin-pass").get("accessToken").toString();
        ensureNamespace(admin, "orders", 1000);
        ensureNamespace(admin, "other", 1000);
        ensureNamespace(admin, "limited", 2);
        ensureUser(admin, "viewer1", "viewer-pass", "viewer", List.of("orders"));
        ensureUser(admin, "operator1", "operator-pass", "operator", List.of("orders"));
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void loginRefreshLogoutAndRoleAndScopeChecks() throws Exception {
        HttpResponse<String> badLogin =
                post("/v1/auth/login", Map.of("username", "admin", "password", "wrong"), null);
        assertEquals(401, badLogin.statusCode());
        assertEquals("UNAUTHENTICATED", code(badLogin.body()));

        Map<String, Object> adminSession = login("admin", "admin-pass");
        String adminToken = adminSession.get("accessToken").toString();
        String adminRefresh = adminSession.get("refreshToken").toString();
        assertNotNull(adminToken);

        HttpResponse<String> me = get("/v1/auth/me", adminToken);
        assertEquals(200, me.statusCode(), me.body());
        assertEquals("admin", Json.readMap(me.body()).get("role"));

        HttpResponse<String> refreshed =
                post("/v1/auth/refresh", Map.of("refreshToken", adminRefresh), null);
        assertEquals(200, refreshed.statusCode(), refreshed.body());
        String newAdminToken = Json.readMap(refreshed.body()).get("accessToken").toString();
        String newRefresh = Json.readMap(refreshed.body()).get("refreshToken").toString();
        assertFalse(newAdminToken.equals(adminToken));
        HttpResponse<String> reused =
                post("/v1/auth/refresh", Map.of("refreshToken", adminRefresh), null);
        assertEquals(401, reused.statusCode());
        HttpResponse<String> logout =
                post("/v1/auth/logout", Map.of("refreshToken", newRefresh), newAdminToken);
        assertEquals(200, logout.statusCode(), logout.body());
        HttpResponse<String> afterLogout =
                post("/v1/auth/refresh", Map.of("refreshToken", newRefresh), null);
        assertEquals(401, afterLogout.statusCode());

        HttpResponse<String> dup =
                post(
                        "/v1/admin/users",
                        Map.of(
                                "username", "viewer1",
                                "password", "viewer-pass",
                                "role", "viewer",
                                "namespaces", List.of("orders")),
                        adminToken);
        assertEquals(409, dup.statusCode());

        String viewerToken = login("viewer1", "viewer-pass").get("accessToken").toString();
        String operatorToken = login("operator1", "operator-pass").get("accessToken").toString();
        assertEquals(200, get("/v1/namespaces/orders/executions", viewerToken).statusCode());
        HttpResponse<String> viewerStart =
                post(
                        "/v1/namespaces/orders/executions",
                        Map.of(
                                "workflowId", "viewer-start",
                                "workflowType", "TestWorkflow",
                                "taskQueue", "orders",
                                "input", Map.of()),
                        viewerToken);
        assertEquals(403, viewerStart.statusCode());
        assertEquals("PERMISSION_DENIED", code(viewerStart.body()));
        assertEquals(403, get("/v1/namespaces/other/executions", viewerToken).statusCode());
        assertEquals(403, get("/v1/admin/users", viewerToken).statusCode());

        HttpResponse<String> operatorStart =
                post(
                        "/v1/namespaces/orders/executions",
                        Map.of(
                                "workflowId", "operator-start-2",
                                "workflowType", "TestWorkflow",
                                "taskQueue", "orders",
                                "input", Map.of()),
                        operatorToken);
        assertTrue(operatorStart.statusCode() == 200 || operatorStart.statusCode() == 201, operatorStart.body());

        Map<String, Object> readKey = createKey(adminToken, "orders", "read");
        Map<String, Object> writeKey = createKey(adminToken, "orders", "write");
        Map<String, Object> workerKey = createKey(adminToken, "orders", "worker");
        Map<String, Object> adminKey = createKey(adminToken, null, "admin");
        String readSecret = readKey.get("apiKey").toString();
        String writeSecret = writeKey.get("apiKey").toString();
        String workerSecret = workerKey.get("apiKey").toString();
        String adminSecret = adminKey.get("apiKey").toString();

        assertEquals(200, get("/v1/namespaces/orders/task-queues", readSecret).statusCode());
        assertEquals(403, get("/v1/namespaces/other/task-queues", readSecret).statusCode());
        assertEquals(
                403,
                put(
                                "/v1/namespaces/orders/task-queues/orders/versioning-rules",
                                Map.of("mode", "NONE"),
                                readSecret)
                        .statusCode());
        assertEquals(
                200,
                put(
                                "/v1/namespaces/orders/task-queues/orders/versioning-rules",
                                Map.of("mode", "NONE"),
                                writeSecret)
                        .statusCode());
        assertEquals(
                403,
                post(
                                "/v1/namespaces/orders/executions",
                                Map.of(
                                        "workflowId", "worker-start",
                                        "workflowType", "TestWorkflow",
                                        "taskQueue", "orders",
                                        "input", Map.of()),
                                workerSecret)
                        .statusCode());
        assertEquals(
                200,
                post(
                                "/v1/admin/users",
                                Map.of(
                                        "username", "admin2",
                                        "password", "admin2-pass",
                                        "role", "viewer",
                                        "namespaces", List.of()),
                                adminSecret)
                        .statusCode());

        // gRPC calls use the same bearer auth and permission checks.
        WorkflowServiceBlockingStub unauthenticated =
                stub.withDeadlineAfter(2, TimeUnit.SECONDS);
        StatusRuntimeException noToken =
                org.junit.jupiter.api.Assertions.assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                unauthenticated.describeTaskQueue(
                                        DescribeTaskQueueRequest.newBuilder()
                                                .setNamespace("orders")
                                                .setTaskQueue("orders")
                                                .build()));
        assertEquals(Status.Code.UNAUTHENTICATED, noToken.getStatus().getCode());

        DescribeTaskQueueResponse described =
                stubWithToken(readSecret)
                        .withDeadlineAfter(2, TimeUnit.SECONDS)
                        .describeTaskQueue(
                                DescribeTaskQueueRequest.newBuilder()
                                        .setNamespace("orders")
                                        .setTaskQueue("orders")
                                        .build());
        assertEquals("orders", described.getName());

        StatusRuntimeException forbiddenStart =
                org.junit.jupiter.api.Assertions.assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                stubWithToken(readSecret)
                                        .withDeadlineAfter(2, TimeUnit.SECONDS)
                                        .startWorkflowExecution(
                                                io.fuseflow.api.v1.StartWorkflowExecutionRequest
                                                        .newBuilder()
                                                        .setNamespace("orders")
                                                        .setWorkflowId("grpc-denied")
                                                        .setWorkflowType("TestWorkflow")
                                                        .setTaskQueue("orders")
                                                        .build()));
        assertEquals(Status.Code.PERMISSION_DENIED, forbiddenStart.getStatus().getCode());

        // Worker key may poll, not start.
        stubWithToken(workerSecret)
                .withDeadlineAfter(2, TimeUnit.SECONDS)
                .pollWorkflowTaskQueue(
                        PollWorkflowTaskQueueRequest.newBuilder()
                                .setNamespace("orders")
                                .setTaskQueue("orders")
                                .setIdentity("worker-key-test")
                                .build());
        StatusRuntimeException workerStart =
                org.junit.jupiter.api.Assertions.assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                stubWithToken(workerSecret)
                                        .withDeadlineAfter(2, TimeUnit.SECONDS)
                                        .startWorkflowExecution(
                                                io.fuseflow.api.v1.StartWorkflowExecutionRequest
                                                        .newBuilder()
                                                        .setNamespace("orders")
                                                        .setWorkflowId("worker-denied")
                                                        .setWorkflowType("TestWorkflow")
                                                        .setTaskQueue("orders")
                                                        .build()));
        assertEquals(Status.Code.PERMISSION_DENIED, workerStart.getStatus().getCode());

        String readKeyId = readKey.get("keyId").toString();
        assertEquals(
                200,
                delete("/v1/admin/api-keys/" + readKeyId, adminToken).statusCode());
        assertEquals(401, get("/v1/namespaces/orders/task-queues", readSecret).statusCode());
    }

    @Test
    void namespaceRateLimitPayloadLimitAndRequestLimit() throws Exception {
        String operatorToken = login("operator1", "operator-pass").get("accessToken").toString();

        Map<String, Object> largeInput = new LinkedHashMap<>();
        largeInput.put("blob", "x".repeat(2 * 1024 * 1024 + 64));
        HttpResponse<String> tooLargePayload =
                post(
                        "/v1/namespaces/orders/executions",
                        Map.of(
                                "workflowId", "payload-too-large",
                                "workflowType", "TestWorkflow",
                                "taskQueue", "orders",
                                "input", largeInput),
                        operatorToken);
        assertEquals(400, tooLargePayload.statusCode(), tooLargePayload.body());
        assertEquals("INVALID_ARGUMENT", code(tooLargePayload.body()));

        HttpResponse<String> tooLargeRequest =
                rawPost(
                        "/v1/auth/login",
                        ("{\"username\":\"admin\",\"password\":\""
                                        + "x".repeat(4 * 1024 * 1024 + 64)
                                        + "\"}")
                                .getBytes(StandardCharsets.UTF_8));
        assertEquals(413, tooLargeRequest.statusCode());

        String adminToken = login("admin", "admin-pass").get("accessToken").toString();
        Map<String, Object> limitedKey = createKey(adminToken, "limited", "read");
        String limitedSecret = limitedKey.get("apiKey").toString();
        boolean throttled = false;
        String retryAfter = null;
        for (int i = 0; i < 20; i++) {
            HttpResponse<String> response = get("/v1/namespaces/limited/task-queues", limitedSecret);
            if (response.statusCode() == 429) {
                throttled = true;
                retryAfter = response.headers().firstValue("Retry-After").orElse(null);
                assertEquals("RESOURCE_EXHAUSTED", code(response.body()));
                break;
            }
        }
        assertTrue(throttled, "namespace rate limit must reject excess requests");
        assertNotNull(retryAfter);

        Map<String, Object> keyLimit = createKey(adminToken, "orders", "read");
        String keySecret = keyLimit.get("apiKey").toString();
        boolean keyThrottled = false;
        for (int i = 0; i < 300; i++) {
            HttpResponse<String> response = get("/v1/namespaces/orders/task-queues", keySecret);
            if (response.statusCode() == 429) {
                keyThrottled = true;
                break;
            }
        }
        assertTrue(keyThrottled, "per-key rate limit must reject excess requests");
    }

    private WorkflowServiceBlockingStub stubWithToken(String token) {
        Metadata metadata = new Metadata();
        metadata.put(
                Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER),
                "Bearer " + token);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    }

    private Map<String, Object> login(String username, String password) throws Exception {
        HttpResponse<String> response =
                post("/v1/auth/login", Map.of("username", username, "password", password), null);
        assertEquals(200, response.statusCode(), response.body());
        return Json.readMap(response.body());
    }

    private void ensureUser(
            String adminToken, String username, String password, String role, List<String> namespaces)
            throws Exception {
        HttpResponse<String> response =
                post(
                        "/v1/admin/users",
                        Map.of(
                                "username", username,
                                "password", password,
                                "role", role,
                                "namespaces", namespaces),
                        adminToken);
        assertTrue(
                response.statusCode() == 200
                        || response.statusCode() == 201
                        || response.statusCode() == 409,
                response.body());
    }

    private void ensureNamespace(String adminToken, String name, int rps) throws Exception {
        HttpResponse<String> response =
                post(
                        "/v1/admin/namespaces",
                        Map.of("name", name, "retentionDays", 30, "apiRateLimitRps", rps),
                        adminToken);
        assertTrue(
                response.statusCode() == 200
                        || response.statusCode() == 201
                        || response.body().contains("ALREADY_EXISTS"),
                response.body());
    }

    private Map<String, Object> createKey(String adminToken, String namespace, String scope)
            throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        if (namespace != null) {
            body.put("namespace", namespace);
        }
        body.put("scope", scope);
        HttpResponse<String> response = post("/v1/admin/api-keys", body, adminToken);
        assertEquals(200, response.statusCode(), response.body());
        return Json.readMap(response.body());
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        return request("GET", path, null, token);
    }

    private HttpResponse<String> delete(String path, String token) throws Exception {
        return request("DELETE", path, null, token);
    }

    private HttpResponse<String> post(String path, Object body, String token) throws Exception {
        return request("POST", path, body, token);
    }

    private HttpResponse<String> put(String path, Object body, String token) throws Exception {
        return request("PUT", path, body, token);
    }

    private HttpResponse<String> request(String method, String path, Object body, String token)
            throws Exception {
        byte[] bytes = body == null ? null : Json.write(body).getBytes(StandardCharsets.UTF_8);
        HttpRequest.Builder builder =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .timeout(Duration.ofSeconds(15))
                        .header("Content-Type", "application/json");
        if (token != null && !token.isBlank()) {
            builder.header("Authorization", "Bearer " + token);
        }
        builder.method(
                method,
                bytes == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(bytes));
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> rawPost(String path, byte[] body) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .timeout(Duration.ofSeconds(15))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                        .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String code(String body) {
        return String.valueOf(Json.readMap(body).get("code"));
    }
}
