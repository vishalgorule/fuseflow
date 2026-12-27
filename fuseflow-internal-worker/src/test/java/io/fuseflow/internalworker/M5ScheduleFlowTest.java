package io.fuseflow.internalworker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Schedule;
import io.fuseflow.persistence.spi.model.ScheduleRun;
import io.fuseflow.contracts.model.WorkflowStatus;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.replay.JsonSupport;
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * F17 integration coverage: schedule creation, interval firing, trigger, patch, pause/unpause
 * catch-up, backfill, overlap SKIP, and delete, driven by the internal worker against the API.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        classes = {io.fuseflow.api.App.class, InternalWorkerConfiguration.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m5-schedule",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m5-schedule-history",
                "fuseflow.matching.inprocess-name=fuseflow-m5-schedule-matching",
                "fuseflow.history.node-id=m5-schedule-history",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.matching.node-id=m5-schedule-matching",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms",
                "fuseflow.internal-worker.inprocess-name=fuseflow-m5-schedule",
                "fuseflow.internal-worker.inprocess-history-name=fuseflow-m5-schedule-history",
                "fuseflow.internal-worker.inprocess-matching-name=fuseflow-m5-schedule-matching",
                "fuseflow.internal-worker.identity=fuseflow-internal-worker-m5-test",
                "fuseflow.internal-worker.rebalance.interval-ms=500"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M5ScheduleFlowTest {

    private static final String IN_PROCESS_NAME = "fuseflow-m5-schedule";

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

    @Autowired MetadataStore metadataStore;

    private final HttpClient http = HttpClient.newHttpClient();
    private ManagedChannel channel;
    private Worker targetWorker;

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
        if (targetWorker != null) {
            targetWorker.shutdown();
            targetWorker = null;
        }
        channel.shutdownNow();
        channel.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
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
            WorkflowContext.current().awaitSignal("finish", Duration.ofSeconds(20));
            return Map.of("done", true);
        }
    }

    @Test
    void scheduleLifecycleFiresTriggersPausesBackfillsAndSkipsOverlap() throws Exception {
        String ns = "m5-orders";
        createNamespace(ns);
        targetWorker =
                Worker.newBuilder()
                        .channel(channel)
                        .namespace(ns)
                        .taskQueue("m5-queue")
                        .identity("m5-target-worker")
                        .maxWorkflowTaskConcurrency(4)
                        .maxActivityConcurrency(4)
                        .activityPollers(1)
                        .addWorkflow(QuickWorkflowImpl.class)
                        .addWorkflow(SlowWorkflowImpl.class)
                        .build();
        targetWorker.start();
        Namespace namespace = metadataStore.getNamespaceByName(ns);
        assertNotNull(namespace);

        Map<String, Object> create = new LinkedHashMap<>();
        create.put("scheduleId", "tick");
        create.put("spec", Map.of("intervalSeconds", 1));
        create.put(
                "action",
                Map.of(
                        "workflowType", "QuickWorkflow",
                        "taskQueue", "m5-queue",
                        "workflowId", "tick-{fireTimeEpochMs}"));
        create.put("overlapPolicy", "SKIP");
        create.put("catchUpWindowMs", 10_000L);
        HttpResponse<String> created =
                send("POST", "/v1/namespaces/" + ns + "/schedules", create);
        assertEquals(201, created.statusCode(), created.body());
        Map<String, Object> createdMap = JsonSupport.readMap(created.body());
        assertEquals("tick", createdMap.get("scheduleId"));
        assertEquals(Boolean.FALSE, createdMap.get("paused"));

        ScheduleRun fired = waitForRun(namespace.namespaceId(), "tick", run -> "STARTED".equals(run.outcome()), 10);
        assertNotNull(fired.workflowId());
        assertNotNull(fired.runId());

        HttpResponse<String> list = send("GET", "/v1/namespaces/" + ns + "/schedules", null);
        assertEquals(200, list.statusCode(), list.body());
        List<?> schedules = (List<?>) JsonSupport.readJson(list.body());
        assertEquals(1, schedules.size());

        Map<String, Object> trigger = new LinkedHashMap<>();
        trigger.put("triggerId", "manual-1");
        HttpResponse<String> triggered =
                send("POST", "/v1/namespaces/" + ns + "/schedules/tick/trigger", trigger);
        assertEquals(200, triggered.statusCode(), triggered.body());
        Map<String, Object> triggerMap = JsonSupport.readMap(triggered.body());
        assertEquals("STARTED", triggerMap.get("outcome"));
        assertNotNull(triggerMap.get("workflowId"));
        assertNotNull(triggerMap.get("runId"));
        Map<String, Object> triggerAgain = JsonSupport.readMap(
                send("POST", "/v1/namespaces/" + ns + "/schedules/tick/trigger", trigger).body());
        assertEquals(triggerMap.get("runId"), triggerAgain.get("runId"));

        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put("jitterMs", 100L);
        patch.put("overlapPolicy", "SKIP");
        HttpResponse<String> patched =
                send("PATCH", "/v1/namespaces/" + ns + "/schedules/tick", patch);
        assertEquals(200, patched.statusCode(), patched.body());
        assertEquals(1, ((Number) JsonSupport.readMap(patched.body()).get("version")).intValue());

        HttpResponse<String> describe =
                send("GET", "/v1/namespaces/" + ns + "/schedules/tick", null);
        assertEquals(200, describe.statusCode(), describe.body());
        assertEquals("tick", JsonSupport.readMap(describe.body()).get("scheduleId"));

        HttpResponse<String> paused =
                send("POST", "/v1/namespaces/" + ns + "/schedules/tick/pause", null);
        assertEquals(200, paused.statusCode(), paused.body());
        assertEquals(Boolean.TRUE, JsonSupport.readMap(paused.body()).get("paused"));
        Thread.sleep(400);
        int runsWhilePaused = metadataStore.listScheduleRuns(namespace.namespaceId(), "tick", 100).size();
        Thread.sleep(1300);
        assertEquals(
                runsWhilePaused,
                metadataStore.listScheduleRuns(namespace.namespaceId(), "tick", 100).size());

        int runsBeforeUnpause =
                metadataStore.listScheduleRuns(namespace.namespaceId(), "tick", 200).size();
        HttpResponse<String> unpaused =
                send("POST", "/v1/namespaces/" + ns + "/schedules/tick/unpause", null);
        assertEquals(200, unpaused.statusCode(), unpaused.body());
        assertEquals(Boolean.FALSE, JsonSupport.readMap(unpaused.body()).get("paused"));
        long unpauseDeadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (System.nanoTime() < unpauseDeadline
                && metadataStore.listScheduleRuns(namespace.namespaceId(), "tick", 200).size()
                        <= runsBeforeUnpause) {
            Thread.sleep(100);
        }
        assertTrue(
                metadataStore.listScheduleRuns(namespace.namespaceId(), "tick", 200).size()
                        > runsBeforeUnpause);

        Instant now = Instant.now();
        Map<String, Object> backfill = new LinkedHashMap<>();
        backfill.put("startTime", now.minusSeconds(3).toString());
        backfill.put("endTime", now.minusMillis(200).toString());
        backfill.put("maxFires", 10);
        HttpResponse<String> backfilled =
                send("POST", "/v1/namespaces/" + ns + "/schedules/tick/backfill", backfill);
        assertEquals(200, backfilled.statusCode(), backfilled.body());
        Map<String, Object> backfillMap = JsonSupport.readMap(backfilled.body());
        assertTrue(((Number) backfillMap.get("scheduled")).intValue() >= 1, backfilled.body());
        assertTrue(((Number) backfillMap.get("started")).intValue() >= 1, backfilled.body());

        Map<String, Object> slow = new LinkedHashMap<>();
        slow.put("scheduleId", "slow");
        slow.put("spec", Map.of("intervalSeconds", 1));
        slow.put(
                "action",
                Map.of(
                        "workflowType", "SlowWorkflow",
                        "taskQueue", "m5-queue",
                        "workflowId", "slow-{fireTimeEpochMs}"));
        slow.put("overlapPolicy", "SKIP");
        slow.put("catchUpWindowMs", 10_000L);
        HttpResponse<String> slowCreated =
                send("POST", "/v1/namespaces/" + ns + "/schedules", slow);
        assertEquals(201, slowCreated.statusCode(), slowCreated.body());
        waitForRun(
                namespace.namespaceId(),
                "slow",
                run -> "SKIPPED".equals(run.outcome()),
                10);

        HttpResponse<String> deletedSlow =
                send("DELETE", "/v1/namespaces/" + ns + "/schedules/slow", null);
        assertEquals(204, deletedSlow.statusCode(), deletedSlow.body());
        assertNull(metadataStore.getSchedule(namespace.namespaceId(), "slow"));
        HttpResponse<String> deletedTick =
                send("DELETE", "/v1/namespaces/" + ns + "/schedules/tick", null);
        assertEquals(204, deletedTick.statusCode(), deletedTick.body());
        assertNull(metadataStore.getSchedule(namespace.namespaceId(), "tick"));
        assertTrue(metadataStore.listSchedules(namespace.namespaceId()).isEmpty());
    }

    private void createNamespace(String name) throws Exception {
        HttpResponse<String> response =
                send(
                        "POST",
                        "/v1/admin/namespaces",
                        Map.of("name", name, "retentionDays", 30, "apiRateLimitRps", 0));
        assertEquals(201, response.statusCode(), response.body());
    }

    private ScheduleRun waitForRun(
            java.util.UUID namespaceId,
            String scheduleId,
            java.util.function.Predicate<ScheduleRun> predicate,
            int timeoutSeconds)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(timeoutSeconds).toNanos();
        while (System.nanoTime() < deadline) {
            for (ScheduleRun run : metadataStore.listScheduleRuns(namespaceId, scheduleId, 200)) {
                if (predicate.test(run)) {
                    return run;
                }
            }
            Thread.sleep(100);
        }
        Schedule schedule = metadataStore.getSchedule(namespaceId, scheduleId);
        throw new AssertionError(
                "Timed out waiting for schedule run; schedule="
                        + schedule
                        + " runs="
                        + metadataStore.listScheduleRuns(namespaceId, scheduleId, 200));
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
            builder.method(method, HttpRequest.BodyPublishers.ofString(JsonSupport.writeJson(body)));
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

}
