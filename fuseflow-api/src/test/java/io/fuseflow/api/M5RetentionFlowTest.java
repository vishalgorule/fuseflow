package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.json.Json;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.worker.Worker;
import io.fuseflow.sdk.workflow.WorkflowContext;

import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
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
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * M5 F14 coverage: short retention deletes closed runs, open runs are never deleted, and
 * namespace graceful/force delete behavior.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m5-retention",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m5-retention-history",
                "fuseflow.matching.inprocess-name=fuseflow-m5-retention-matching",
                "fuseflow.history.node-id=m5-retention-history",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.history.retention-override=1s",
                "fuseflow.history.archive-alert-window=300ms",
                "fuseflow.matching.node-id=m5-retention-matching",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M5RetentionFlowTest {

    private static final String IN_PROCESS_NAME = "fuseflow-m5-retention";

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

    @Autowired HistoryEngine historyEngine;
    @Autowired ArchivalStore archivalStore;

    private final HttpClient http = HttpClient.newHttpClient();
    private ManagedChannel channel;
    private Worker worker;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("fuseflow.migrate-on-start", () -> "true");
        registry.add("fuseflow.shard-count", () -> "256");
    }

    @BeforeEach
    void setUp() {
        channel = InProcessChannelBuilder.forName(IN_PROCESS_NAME).directExecutor().build();
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (worker != null) {
            worker.shutdown();
            worker = null;
        }
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    @WorkflowInterface
    public interface QuickWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> input);
    }

    public static final class QuickWorkflowImpl implements QuickWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> input) {
            return Map.of("ok", true);
        }
    }

    @WorkflowInterface
    public interface SlowWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> input);
    }

    public static final class SlowWorkflowImpl implements SlowWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> input) {
            WorkflowContext.current().awaitSignal("finish", Duration.ofSeconds(30));
            return Map.of("done", true);
        }
    }

    @Test
    void closedRunDisappearsAfterShortRetentionAndOpenRunIsKept() throws Exception {
        String ns = "m5-ret-" + UUID.randomUUID().toString().substring(0, 8);
        createNamespace(ns);
        worker =
                Worker.newBuilder()
                        .channel(channel)
                        .namespace(ns)
                        .taskQueue("q")
                        .identity("m5-ret-worker")
                        .maxWorkflowTaskConcurrency(4)
                        .maxActivityConcurrency(4)
                        .activityPollers(1)
                        .addWorkflow(QuickWorkflowImpl.class)
                        .addWorkflow(SlowWorkflowImpl.class)
                        .build();
        worker.start();

        start(ns, "closed-1", "QuickWorkflow");
        waitForStatus(ns, "closed-1", "COMPLETED", Duration.ofSeconds(10));
        HttpResponse<String> history = get("/v1/namespaces/" + ns + "/executions/closed-1/history");
        assertEquals(200, history.statusCode(), history.body());
        assertFalse(history.body().contains("\"archived\":true"));

        waitForGone(ns, "closed-1", Duration.ofSeconds(10));

        start(ns, "open-1", "SlowWorkflow");
        waitForStatus(ns, "open-1", "RUNNING", Duration.ofSeconds(10));
        Thread.sleep(2200);
        HttpResponse<String> openHistory = get("/v1/namespaces/" + ns + "/executions/open-1/history");
        assertEquals(200, openHistory.statusCode(), openHistory.body());
        assertEquals("RUNNING", describeStatus(ns, "open-1"));

        HttpResponse<String> blocked = delete("/v1/admin/namespaces/" + ns, false);
        assertEquals(412, blocked.statusCode(), blocked.body());
        HttpResponse<String> forced = delete("/v1/admin/namespaces/" + ns, true);
        assertEquals(204, forced.statusCode(), forced.body());
        assertEquals(404, get("/v1/admin/namespaces/" + ns).statusCode());
    }

    @Test
    void archivalFailurePostponesDeleteAlertsAndRecoveryUsesNamespaceUri() throws Exception {
        SwitchableArchivalStore store = (SwitchableArchivalStore) archivalStore;
        store.reset();
        store.fail(true);
        try {
            String ns = "m5-arch-" + UUID.randomUUID().toString().substring(0, 8);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("name", ns);
            body.put("retentionDays", 30);
            body.put("historyArchival", true);
            body.put("visibilityArchival", true);
            body.put("archivalUri", "s3://tenant-bucket/tenant-prefix");
            HttpResponse<String> created = send("POST", "/v1/admin/namespaces", body);
            assertEquals(201, created.statusCode(), created.body());

            worker =
                    Worker.newBuilder()
                            .channel(channel)
                            .namespace(ns)
                            .taskQueue("q")
                            .identity("m5-arch-worker")
                            .maxWorkflowTaskConcurrency(4)
                            .maxActivityConcurrency(4)
                            .activityPollers(1)
                            .addWorkflow(QuickWorkflowImpl.class)
                            .build();
            worker.start();
            String runId = start(ns, "archived-1", "QuickWorkflow");
            waitForStatus(ns, "archived-1", "COMPLETED", Duration.ofSeconds(10));

            long alertDeadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < alertDeadline && historyEngine.activeAlerts().isEmpty()) {
                Thread.sleep(100);
            }
            assertFalse(historyEngine.activeAlerts().isEmpty(), "archive failure alert was not raised");
            HttpResponse<String> liveHistory =
                    get("/v1/namespaces/" + ns + "/executions/archived-1/history");
            assertEquals(200, liveHistory.statusCode(), liveHistory.body());
            assertFalse(liveHistory.body().contains("\"archived\":true"));

            store.fail(false);
            HttpResponse<String> archived = waitForArchived(ns, "archived-1", Duration.ofSeconds(15));
            assertTrue(archived.body().contains("\"archived\":true"), archived.body());
            assertTrue(archived.body().contains("WorkflowExecutionStarted"), archived.body());
            assertEquals(
                    "s3://tenant-bucket/tenant-prefix",
                    store.historyArchivalUri(UUID.fromString(runId)));
            assertEquals(
                    "s3://tenant-bucket/tenant-prefix",
                    store.visibilityArchivalUri(UUID.fromString(runId)));
            assertTrue(historyEngine.activeAlerts().isEmpty());
        } finally {
            store.reset();
        }
    }

    @Test
    void namespaceDeleteWithoutForceWorksWhenNoOpenRunsOrSchedules() throws Exception {
        String ns = "m5-del-" + UUID.randomUUID().toString().substring(0, 8);
        createNamespace(ns);
        worker =
                Worker.newBuilder()
                        .channel(channel)
                        .namespace(ns)
                        .taskQueue("q")
                        .identity("m5-del-worker")
                        .maxWorkflowTaskConcurrency(4)
                        .maxActivityConcurrency(4)
                        .activityPollers(1)
                        .addWorkflow(QuickWorkflowImpl.class)
                        .build();
        worker.start();
        start(ns, "done-1", "QuickWorkflow");
        waitForStatus(ns, "done-1", "COMPLETED", Duration.ofSeconds(10));
        HttpResponse<String> deleted = delete("/v1/admin/namespaces/" + ns, false);
        assertEquals(204, deleted.statusCode(), deleted.body());
        assertEquals(404, get("/v1/admin/namespaces/" + ns).statusCode());
    }

    private void createNamespace(String name) throws Exception {
        HttpResponse<String> response =
                send("POST", "/v1/admin/namespaces", Map.of("name", name, "retentionDays", 30));
        assertEquals(201, response.statusCode(), response.body());
    }

    private String start(String ns, String workflowId, String workflowType) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workflowId", workflowId);
        body.put("workflowType", workflowType);
        body.put("taskQueue", "q");
        body.put("input", Map.of());
        HttpResponse<String> response =
                send("POST", "/v1/namespaces/" + ns + "/executions", body);
        assertEquals(200, response.statusCode(), response.body());
        return Json.string(Json.readMap(response.body()), "runId");
    }

    private HttpResponse<String> waitForArchived(String ns, String workflowId, Duration timeout)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        HttpResponse<String> last = null;
        while (System.nanoTime() < deadline) {
            last = get("/v1/namespaces/" + ns + "/executions/" + workflowId + "/history");
            if (last.statusCode() == 200 && last.body().contains("\"archived\":true")) {
                return last;
            }
            Thread.sleep(100);
        }
        throw new AssertionError(
                "Workflow " + workflowId + " was not archived; last="
                        + (last == null ? "none" : last.statusCode() + " " + last.body()));
    }

    private String describeStatus(String ns, String workflowId) throws Exception {
        HttpResponse<String> response =
                get("/v1/namespaces/" + ns + "/executions/" + workflowId);
        assertEquals(200, response.statusCode(), response.body());
        Object status = Json.readMap(response.body()).get("status");
        return status == null ? null : String.valueOf(status);
    }

    private void waitForStatus(String ns, String workflowId, String expected, Duration timeout)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        String last = null;
        while (System.nanoTime() < deadline) {
            last = describeStatus(ns, workflowId);
            if (expected.equals(last)) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError(
                "Workflow " + workflowId + " did not reach " + expected + ", last=" + last);
    }

    private void waitForGone(String ns, String workflowId, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            HttpResponse<String> response =
                    get("/v1/namespaces/" + ns + "/executions/" + workflowId + "/history");
            if (response.statusCode() == 404) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Workflow " + workflowId + " was not deleted by retention");
    }

    private HttpResponse<String> get(String path) throws Exception {
        return send("GET", path, null);
    }

    private HttpResponse<String> delete(String path, boolean force) throws Exception {
        return send("DELETE", path + (force ? "?force=true" : ""), null);
    }

    private HttpResponse<String> send(String method, String path, Object body) throws Exception {
        HttpRequest.Builder builder =
                HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + path))
                        .timeout(Duration.ofSeconds(20));
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofString(Json.write(body)));
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
}
