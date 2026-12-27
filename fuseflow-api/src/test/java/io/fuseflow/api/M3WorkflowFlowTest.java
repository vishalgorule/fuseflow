package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.fuseflow.api.v1.PollActivityTaskQueueRequest;
import io.fuseflow.api.v1.PollActivityTaskQueueResponse;
import io.fuseflow.api.v1.PollWorkflowTaskQueueRequest;
import io.fuseflow.api.v1.PollWorkflowTaskQueueResponse;
import io.fuseflow.api.v1.RespondActivityTaskCompletedRequest;
import io.fuseflow.api.v1.RespondWorkflowTaskCompletedRequest;
import io.fuseflow.api.v1.StickyAttributes;
import io.fuseflow.api.v1.WorkerCommand;
import io.fuseflow.api.v1.WorkflowServiceGrpc;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.matching.WorkflowTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.matching.engine.MatchingEngine;
import io.fuseflow.matching.engine.MatchingRuntime;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;
import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.worker.ActivityContext;
import io.fuseflow.sdk.worker.Worker;
import io.fuseflow.sdk.workflow.WorkflowContext;

import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * M3 integration coverage: real SDK workers over gRPC, sticky delta and sticky miss fallback,
 * server-side activity retries, timeouts and fencing, matching failover, rate limits, backlog caps,
 * describe, and no-poller alerts (C1, C2, C4, C7, C12).
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m3-test",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m3-test-history",
                "fuseflow.matching.inprocess-name=fuseflow-m3-test-matching",
                "fuseflow.history.node-id=m3-test-node",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.matching.node-id=m3-test-matching",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms",
                "fuseflow.matching.alert-window=300ms",
                "fuseflow.matching.poller-active-window=5s"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M3WorkflowFlowTest {

    private static final String IN_PROCESS_NAME = "fuseflow-m3-test";
    private static final AtomicInteger ACTIVITY_ATTEMPTS = new AtomicInteger();
    private static final List<String> ACTIVITY_IDEMPOTENCY_KEYS =
            java.util.Collections.synchronizedList(new java.util.ArrayList<>());
    private static volatile boolean failFirstAttempt;

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

    @Autowired TaskStore taskStore;
    @Autowired MetadataStore metadataStore;
    @Autowired MatchingRuntime matchingRuntime;

    private final HttpClient http = HttpClient.newHttpClient();
    private ManagedChannel channel;
    private WorkflowServiceGrpc.WorkflowServiceBlockingStub stub;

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
        ACTIVITY_ATTEMPTS.set(0);
        ACTIVITY_IDEMPOTENCY_KEYS.clear();
        failFirstAttempt = false;
        channel = InProcessChannelBuilder.forName(IN_PROCESS_NAME).directExecutor().build();
        stub = WorkflowServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    @WorkflowInterface
    public interface OrderFlowWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class OrderFlowWorkflowImpl implements OrderFlowWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            Object activityResult =
                    WorkflowContext.current().executeActivity("TestPaymentActivity", request);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("status", "ok");
            result.put("charged", ((Map<?, ?>) activityResult).get("charged"));
            return result;
        }
    }

    @ActivityInterface
    public interface TestPaymentActivity {
        @ActivityMethod
        Map<String, Object> charge(Map<String, Object> request);
    }

    public static final class TestPaymentActivityImpl implements TestPaymentActivity {
        @Override
        public Map<String, Object> charge(Map<String, Object> request) {
            int attempt = ACTIVITY_ATTEMPTS.incrementAndGet();
            ACTIVITY_IDEMPOTENCY_KEYS.add(ActivityContext.current().idempotencyKey());
            if (failFirstAttempt && attempt == 1) {
                throw new IllegalStateException("first attempt fails");
            }
            ActivityContext.current().heartbeat(Map.of("step", "charging"));
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("charged", true);
            result.put("amount", request.get("amount"));
            return result;
        }
    }

    @Test
    void sdkWorkerCompletesWorkflowWithServerSideActivityRetryAndStickyDelta() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m3-retry")));
        failFirstAttempt = true;
        String workflowId = "order-retry-1";
        startWorkflow(ns, workflowId, "OrderFlowWorkflow", "orders", Map.of("amount", 10));

        Worker worker = newWorker(ns, "orders", "worker-1");
        worker.start();
        try {
            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(15));
            List<Map<String, Object>> events = history(ns, workflowId);

            long activityFailed =
                    events.stream()
                            .filter(e -> "ActivityTaskFailed".equals(e.get("eventType")))
                            .filter(
                                    e -> {
                                        Map<String, Object> data = eventData(e);
                                        return "RETRY".equals(data.get("retryState"));
                                    })
                            .count();
            assertEquals(1, activityFailed);
            long activityCompleted =
                    events.stream()
                            .filter(e -> "ActivityTaskCompleted".equals(e.get("eventType")))
                            .count();
            assertEquals(1, activityCompleted);
            long workflowTaskStarts =
                    events.stream()
                            .filter(e -> "WorkflowTaskStarted".equals(e.get("eventType")))
                            .count();
            assertEquals(2, workflowTaskStarts);
            Map<String, Object> secondWorkflowScheduled =
                    events.stream()
                            .filter(e -> "WorkflowTaskScheduled".equals(e.get("eventType")))
                            .map(M3WorkflowFlowTest::eventData)
                            .filter(data -> "orders:worker-1".equals(data.get("stickyQueueName")))
                            .findFirst()
                            .orElse(null);
            assertNotNull(
                    secondWorkflowScheduled,
                    "The next workflow task must be routed to the worker sticky queue");
            Map<String, Object> description = describe(ns, workflowId);
            assertEquals("COMPLETED", description.get("status"));
            assertEquals(2, ACTIVITY_IDEMPOTENCY_KEYS.size());
            assertNotNull(ACTIVITY_IDEMPOTENCY_KEYS.get(0));
            assertEquals(
                    ACTIVITY_IDEMPOTENCY_KEYS.get(0), ACTIVITY_IDEMPOTENCY_KEYS.get(1));
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void c1KilledWorkflowWorkerTimesOutAndAnotherWorkerCompletes() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m3-c1-wf")));
        String workflowId = "order-c1-wf";
        Map<String, Object> startBody = new LinkedHashMap<>();
        startBody.put("workflowId", workflowId);
        startBody.put("workflowType", "OrderFlowWorkflow");
        startBody.put("taskQueue", "orders");
        startBody.put("input", Map.of("amount", 5));
        startBody.put("workflowTaskTimeoutMs", 400);
        HttpResponse<String> start = post("/v1/namespaces/" + ns + "/executions", startBody);
        assertEquals(200, start.statusCode(), start.body());

        PollWorkflowTaskQueueResponse abandoned =
                pollWorkflow(ns, "orders", "killed-worker");
        assertFalse(abandoned.getTaskToken().isEmpty());
        // The worker is killed before it responds; the server start-to-close timer must retry.

        Worker worker = newWorker(ns, "orders", "replacement-worker");
        worker.start();
        try {
            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(15));
            List<Map<String, Object>> events = history(ns, workflowId);
            assertTrue(
                    events.stream()
                            .anyMatch(
                                    e ->
                                            "WorkflowTaskTimedOut"
                                                    .equals(e.get("eventType"))));
            assertEquals(
                    1,
                    events.stream()
                            .filter(e -> "ActivityTaskCompleted".equals(e.get("eventType")))
                            .count());
            assertEquals(
                    3,
                    events.stream()
                            .filter(e -> "WorkflowTaskStarted".equals(e.get("eventType")))
                            .count());
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void c1KilledActivityWorkerTimesOutAndReplacementCompletesRetriedAttempt() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m3-c1-act")));
        String workflowId = "order-c1-act";
        startWorkflow(ns, workflowId, "OrderFlowWorkflow", "orders", Map.of("amount", 7));

        PollWorkflowTaskQueueResponse workflowTask = pollWorkflow(ns, "orders", "setup-worker");
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("activityId", "act-1");
        attributes.put("activityType", "TestPaymentActivity");
        attributes.put("input", Map.of("amount", 7));
        attributes.put("startToCloseTimeoutMs", 400);
        Map<String, Object> retryPolicy = new LinkedHashMap<>();
        retryPolicy.put("maxAttempts", 2);
        retryPolicy.put("initialIntervalMs", 100);
        retryPolicy.put("backoffCoefficient", 1.0);
        retryPolicy.put("maxIntervalMs", 100);
        attributes.put("retryPolicy", retryPolicy);
        stub.respondWorkflowTaskCompleted(
                RespondWorkflowTaskCompletedRequest.newBuilder()
                        .setTaskToken(workflowTask.getTaskToken())
                        .setIdentity("setup-worker")
                        .addCommands(command("ScheduleActivityTask", attributes))
                        .build());

        PollActivityTaskQueueResponse abandoned = pollActivity(ns, "orders", "killed-act-worker");
        assertFalse(abandoned.getTaskToken().isEmpty());
        // The activity worker is killed; the start-to-close timer retries server-side.
        Thread.sleep(900);

        Worker worker = newWorker(ns, "orders", "activity-replacement");
        worker.start();
        try {
            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(15));
            List<Map<String, Object>> events = history(ns, workflowId);
            assertTrue(
                    events.stream()
                            .anyMatch(
                                    e -> {
                                        if (!"ActivityTaskTimedOut".equals(e.get("eventType"))) {
                                            return false;
                                        }
                                        Map<String, Object> data = eventData(e);
                                        return "START_TO_CLOSE".equals(data.get("timeoutType"))
                                                && "RETRY".equals(data.get("retryState"));
                                    }));
            List<Map<String, Object>> completed =
                    events.stream()
                            .filter(e -> "ActivityTaskCompleted".equals(e.get("eventType")))
                            .toList();
            assertEquals(1, completed.size());
            assertEquals(2, ((Number) eventData(completed.get(0)).get("attempt")).intValue());
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void c2StickyMissFallsBackToFullReplayOnNormalQueue() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m3-c2")));
        String workflowId = "order-c2";
        startWorkflow(ns, workflowId, "OrderFlowWorkflow", "orders", Map.of("amount", 9));

        // Simulate worker A completing the first task with sticky state, then dying.
        PollWorkflowTaskQueueResponse firstTask = pollWorkflow(ns, "orders", "worker-a");
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("activityId", "act-1");
        attributes.put("activityType", "TestPaymentActivity");
        attributes.put("input", Map.of("amount", 9));
        stub.respondWorkflowTaskCompleted(
                RespondWorkflowTaskCompletedRequest.newBuilder()
                        .setTaskToken(firstTask.getTaskToken())
                        .setIdentity("worker-a")
                        .addCommands(command("ScheduleActivityTask", attributes))
                        .setStickyAttributes(
                                StickyAttributes.newBuilder()
                                        .setTaskQueue("orders:worker-a")
                                        .setScheduleToStartTimeoutMs(5_000)
                                        .build())
                        .build());
        PollActivityTaskQueueResponse activity = pollActivity(ns, "orders", "worker-a");
        stub.respondActivityTaskCompleted(
                RespondActivityTaskCompletedRequest.newBuilder()
                        .setTaskToken(activity.getTaskToken())
                        .setResult(ByteString.copyFromUtf8(Json.write(Map.of("charged", true))))
                        .build());
        // Give the history engine a moment to enqueue the sticky next task.
        Thread.sleep(200);

        // A new worker starts with the same identity and an empty sticky cache.
        Worker worker = newWorker(ns, "orders", "worker-a");
        worker.start();
        try {
            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(15));
            List<Map<String, Object>> events = history(ns, workflowId);
            assertTrue(
                    events.stream()
                            .anyMatch(
                                    e -> {
                                        if (!"WorkflowTaskFailed".equals(e.get("eventType"))) {
                                            return false;
                                        }
                                        Map<String, Object> data = eventData(e);
                                        return "STICKY_STATE_MISSING"
                                                .equals(data.get("cause"));
                                    }));
            assertEquals(
                    1,
                    events.stream()
                            .filter(e -> "ActivityTaskCompleted".equals(e.get("eventType")))
                            .count());
            assertEquals("COMPLETED", describe(ns, workflowId).get("status"));
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void c4DuplicateActivityResultIsRejectedAndStateHasOneResult() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m3-c4")));
        String workflowId = "order-c4";
        startWorkflow(ns, workflowId, "OrderFlowWorkflow", "orders", Map.of("amount", 3));

        PollWorkflowTaskQueueResponse workflowTask = pollWorkflow(ns, "orders", "worker-c4");
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("activityId", "act-1");
        attributes.put("activityType", "TestPaymentActivity");
        attributes.put("input", Map.of("amount", 3));
        stub.respondWorkflowTaskCompleted(
                RespondWorkflowTaskCompletedRequest.newBuilder()
                        .setTaskToken(workflowTask.getTaskToken())
                        .setIdentity("worker-c4")
                        .addCommands(command("ScheduleActivityTask", attributes))
                        .build());
        PollActivityTaskQueueResponse activity = pollActivity(ns, "orders", "worker-c4");
        RespondActivityTaskCompletedRequest completed =
                RespondActivityTaskCompletedRequest.newBuilder()
                        .setTaskToken(activity.getTaskToken())
                        .setResult(ByteString.copyFromUtf8(Json.write(Map.of("charged", true))))
                        .build();
        stub.respondActivityTaskCompleted(completed);
        StatusRuntimeException duplicate =
                assertThrows(
                        StatusRuntimeException.class,
                        () -> stub.respondActivityTaskCompleted(completed));
        assertEquals(Status.Code.FAILED_PRECONDITION, duplicate.getStatus().getCode());
        List<Map<String, Object>> events = history(ns, workflowId);
        assertEquals(
                1,
                events.stream()
                        .filter(e -> "ActivityTaskCompleted".equals(e.get("eventType")))
                        .count());
    }

    @Test
    void c12NoPollerAlertFiresThenWorkerDrainsQueue() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m3-c12")));
        String workflowId = "order-c12";
        String queue = "c12-queue";
        startWorkflow(ns, workflowId, "OrderFlowWorkflow", queue, Map.of("amount", 4));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        boolean alerted = false;
        while (System.nanoTime() < deadline) {
            UUID namespaceId = metadataStore.getNamespaceByName(ns).namespaceId();
            if (matchingRuntime.activeAlerts().contains(namespaceId + "/" + queue)) {
                alerted = true;
                break;
            }
            Thread.sleep(50);
        }
        assertTrue(alerted, "No-poller alert must fire while the queue has backlog and no pollers");
        TaskQueueDescription during = matchingRuntime.engine().describe(
                metadataStore.getNamespaceByName(ns).namespaceId(), queue);
        assertTrue(during.noPollerAlert());
        assertTrue(during.readyBacklog() >= 1);

        Worker worker = newWorker(ns, queue, "worker-c12");
        worker.start();
        try {
            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(15));
            long clearDeadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            TaskQueueDescription after = null;
            while (System.nanoTime() < clearDeadline) {
                after = matchingRuntime.engine().describe(
                        metadataStore.getNamespaceByName(ns).namespaceId(), queue);
                if (!after.noPollerAlert() && after.readyBacklog() == 0) {
                    break;
                }
                Thread.sleep(50);
            }
            assertNotNull(after);
            assertFalse(after.noPollerAlert());
            assertEquals(0, after.readyBacklog());
            assertFalse(after.pollers().isEmpty());
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void matchingRateLimitsBacklogCapsDescribeAndFailover() throws Exception {
        Instant fixed = Instant.parse("2026-06-01T00:00:00Z");
        Clock clock = Clock.fixed(fixed, java.time.ZoneOffset.UTC);
        String base = randomName("m3-match");
        Namespace nsLimit = registerNamespaceDirect(base + "-limit", 0);
        TaskQueueMetadata q = metadataStore.getOrCreateTaskQueue(nsLimit.namespaceId(), "q1", fixed);
        metadataStore.upsertTaskQueue(
                TaskQueueMetadata.builder()
                        .namespaceId(q.namespaceId())
                        .name(q.name())
                        .partitionCount(q.partitionCount())
                        .rateLimitOpsPerSec(1)
                        .createdAt(q.createdAt())
                        .lastUsedAt(fixed)
                        .build());
        MatchingEngine rateEngine = engine("rate-node", clock, 100_000);
        rateEngine.enqueueWorkflowTask(workflowRequest(nsLimit, "q1", "wf-rate-1", 2, 1));
        StoreException.ResourceExhausted queueLimited =
                assertThrows(
                        StoreException.ResourceExhausted.class,
                        () ->
                                rateEngine.enqueueWorkflowTask(
                                        workflowRequest(nsLimit, "q1", "wf-rate-2", 2, 1)));
        assertNotNull(queueLimited.getMessage());

        Namespace nsNamespace = registerNamespaceDirect(base + "-ns", 1);
        MatchingEngine nsEngine = engine("ns-node", clock, 100_000);
        nsEngine.enqueueWorkflowTask(
                workflowRequest(nsNamespace, "q-a", "wf-ns-1", 2, 1));
        assertThrows(
                StoreException.ResourceExhausted.class,
                () ->
                        nsEngine.enqueueWorkflowTask(
                                workflowRequest(nsNamespace, "q-b", "wf-ns-2", 2, 1)));

        Namespace nsCap = registerNamespaceDirect(base + "-cap", 0);
        MatchingEngine capEngine = engine("cap-node", clock, 1);
        // Same workflow id routes both tasks to the same partition.
        capEngine.enqueueWorkflowTask(workflowRequest(nsCap, "q-cap", "wf-cap", 2, 1));
        assertThrows(
                StoreException.ResourceExhausted.class,
                () ->
                        capEngine.enqueueWorkflowTask(
                                workflowRequest(nsCap, "q-cap", "wf-cap", 3, 1)));

        Namespace nsDesc = registerNamespaceDirect(base + "-desc", 0);
        MatchingEngine descEngine = engine("desc-node", clock, 100_000);
        PollWorkflowTaskRequest emptyPoll =
                new PollWorkflowTaskRequest(
                        nsDesc.namespaceId(),
                        "q-desc",
                        0,
                        "desc-worker",
                        null,
                        null,
                        false,
                        Duration.ZERO);
        assertTrue(descEngine.pollWorkflowTask(emptyPoll).isEmpty());
        descEngine.enqueueWorkflowTask(
                workflowRequest(nsDesc, "q-desc", "wf-desc", 3, 1));
        TaskQueueDescription description =
                descEngine.describe(nsDesc.namespaceId(), "q-desc");
        assertEquals(4, description.partitionCount());
        assertTrue(description.readyBacklog() >= 1);
        assertTrue(
                description.pollers().stream()
                        .anyMatch(
                                poller ->
                                        "desc-worker".equals(poller.identity())
                                                && !poller.sticky()
                                                && "normal:0".equals(poller.partitionKey())));
        assertEquals(0, description.rateLimitOpsPerSec() == null ? 0 : description.rateLimitOpsPerSec());

        // C7: matching node A owns a partition and dies without releasing. After the lease expires,
        // node B takes ownership and drains the durable backlog; the old owner is fenced.
        Namespace nsFail = registerNamespaceDirect(base + "-fail", 0);
        MatchingEngine nodeA =
                new MatchingEngine(
                        taskStore,
                        metadataStore,
                        Clock.systemUTC(),
                        "fail-node-a",
                        Duration.ofSeconds(1),
                        Duration.ofMillis(10),
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(305),
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(60),
                        100_000);
        MatchingEngine nodeB =
                new MatchingEngine(
                        taskStore,
                        metadataStore,
                        Clock.systemUTC(),
                        "fail-node-b",
                        Duration.ofSeconds(1),
                        Duration.ofMillis(10),
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(305),
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(60),
                        100_000);
        String failWorkflowId = "wf-failover";
        nodeA.enqueueWorkflowTask(
                workflowRequest(nsFail, "q-fail", failWorkflowId, 2, 1));
        int partitionIndex = Math.floorMod(failWorkflowId.hashCode(), 4);
        PollWorkflowTaskRequest nodeBPoll =
                new PollWorkflowTaskRequest(
                        nsFail.namespaceId(),
                        "q-fail",
                        partitionIndex,
                        "fail-worker-b",
                        null,
                        null,
                        false,
                        Duration.ZERO);
        assertTrue(nodeB.pollWorkflowTask(nodeBPoll).isEmpty());
        Thread.sleep(1_300);
        var task = nodeB.pollWorkflowTask(nodeBPoll).orElseThrow();
        assertEquals(failWorkflowId, task.routingKey());
        assertTrue(nodeB.pollWorkflowTask(nodeBPoll).isEmpty(), "No duplicate delivery");
        TaskQueueDescription afterDrain =
                nodeB.describe(nsFail.namespaceId(), "q-fail");
        assertEquals(0, afterDrain.readyBacklog());
        assertEquals(1, afterDrain.dispatchedBacklog());
        nodeB.ack(task);
        nodeA.ack(task); // stale owner is fenced and does not change the newer delivery
        assertEquals(0, nodeB.describe(nsFail.namespaceId(), "q-fail").dispatchedBacklog());
        assertThrows(
                StoreException.Conflict.class,
                () ->
                        nodeA.enqueueWorkflowTask(
                                workflowRequest(nsFail, "q-fail", failWorkflowId, 3, 1)));
    }

    private Worker newWorker(String ns, String queue, String identity) {
        return Worker.newBuilder()
                .channel(channel)
                .namespace(ns)
                .taskQueue(queue)
                .identity(identity)
                .stickyScheduleToStartTimeout(Duration.ofSeconds(5))
                .maxWorkflowTaskConcurrency(4)
                .maxActivityConcurrency(8)
                .activityPollers(4)
                .maxCachedWorkflows(64)
                .shutdownTimeout(Duration.ofMillis(500))
                .addWorkflow(OrderFlowWorkflowImpl.class)
                .addActivity(TestPaymentActivityImpl.class)
                .build();
    }

    private MatchingEngine engine(String nodeId, Clock clock, long backlogCap) {
        return new MatchingEngine(
                taskStore,
                metadataStore,
                clock,
                nodeId,
                Duration.ofSeconds(20),
                Duration.ofMillis(10),
                Duration.ofSeconds(15),
                Duration.ofSeconds(305),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                backlogCap);
    }

    private Namespace registerNamespaceDirect(String name, int taskQueueRateLimitOps) {
        Instant now = Instant.now();
        return metadataStore.createNamespace(
                Namespace.builder()
                        .namespaceId(UUID.randomUUID())
                        .name(name)
                        .status(Namespace.NamespaceStatus.REGISTERED)
                        .retentionDays(30)
                        .taskQueueRateLimitOps(taskQueueRateLimitOps)
                        .version(0)
                        .createdAt(now)
                        .updatedAt(now)
                        .build());
    }

    private static WorkflowTaskRequest workflowRequest(
            Namespace namespace, String queue, String workflowId, long scheduledEventId, int attempt) {
        return new WorkflowTaskRequest(
                namespace.namespaceId(),
                queue,
                workflowId,
                UUID.randomUUID(),
                scheduledEventId,
                attempt);
    }

    private static WorkerCommand command(String type, Map<String, Object> attributes) {
        return WorkerCommand.newBuilder()
                .setCommandType(type)
                .setAttributes(ByteString.copyFromUtf8(Json.write(attributes)))
                .build();
    }

    private PollWorkflowTaskQueueResponse pollWorkflow(String ns, String queue, String identity) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            PollWorkflowTaskQueueResponse response =
                    stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                            .pollWorkflowTaskQueue(
                                    PollWorkflowTaskQueueRequest.newBuilder()
                                            .setNamespace(ns)
                                            .setTaskQueue(queue)
                                            .setIdentity(identity)
                                            .build());
            if (!response.getTaskToken().isEmpty()) {
                return response;
            }
        }
        throw new AssertionError("No workflow task arrived");
    }

    private PollActivityTaskQueueResponse pollActivity(String ns, String queue, String identity) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            PollActivityTaskQueueResponse response =
                    stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                            .pollActivityTaskQueue(
                                    PollActivityTaskQueueRequest.newBuilder()
                                            .setNamespace(ns)
                                            .setTaskQueue(queue)
                                            .setIdentity(identity)
                                            .build());
            if (!response.getTaskToken().isEmpty()) {
                return response;
            }
        }
        throw new AssertionError("No activity task arrived");
    }

    private String newNamespace(Map<String, Object> body) throws Exception {
        String name = String.valueOf(body.get("name"));
        HttpResponse<String> response = post("/v1/admin/namespaces", body);
        assertEquals(201, response.statusCode(), response.body());
        return name;
    }

    private void startWorkflow(
            String ns, String workflowId, String type, String queue, Map<String, Object> input)
            throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workflowId", workflowId);
        body.put("workflowType", type);
        body.put("taskQueue", queue);
        body.put("input", input);
        HttpResponse<String> response = post("/v1/namespaces/" + ns + "/executions", body);
        assertEquals(200, response.statusCode(), response.body());
    }

    private void waitForStatus(String ns, String workflowId, String expected, Duration timeout)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        String last = null;
        while (System.nanoTime() < deadline) {
            Map<String, Object> description = describe(ns, workflowId);
            last = String.valueOf(description.get("status"));
            if (expected.equals(last)) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError(
                "Workflow " + workflowId + " did not reach " + expected + ", last=" + last);
    }

    private Map<String, Object> describe(String ns, String workflowId) throws Exception {
        HttpResponse<String> response =
                get("/v1/namespaces/" + ns + "/executions/" + workflowId);
        assertEquals(200, response.statusCode(), response.body());
        return Json.readMap(response.body());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> history(String ns, String workflowId) throws Exception {
        HttpResponse<String> response =
                get("/v1/namespaces/" + ns + "/executions/" + workflowId + "/history");
        assertEquals(200, response.statusCode(), response.body());
        Map<String, Object> body = Json.readMap(response.body());
        return (List<Map<String, Object>>) body.get("events");
    }

    private static Map<String, Object> eventData(Map<String, Object> event) {
        Object data = event.get("data");
        if (data instanceof Map<?, ?> map) {
            Map<String, Object> result = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                result.put(String.valueOf(entry.getKey()), entry.getValue());
            }
            return result;
        }
        return Json.readMap(String.valueOf(data));
    }

    private HttpResponse<String> post(String path, Object body) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(Json.write(body)))
                        .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .GET()
                        .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String randomName(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }
}
