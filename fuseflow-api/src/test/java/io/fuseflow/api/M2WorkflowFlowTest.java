package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.VisibilityStore;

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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * End-to-end M2 flow: start workflow, worker poll, complete activity, complete workflow, visibility
 * list/count, unknown type waiting, terminate, and recovery with a fresh engine reading the store.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M2WorkflowFlowTest {

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

    @Autowired
    ExecutionStore executionStore;

    @Autowired
    MetadataStore metadataStore;

    @Autowired
    VisibilityStore visibilityStore;

    @Autowired
    MatchingStub matchingStub;

    @Autowired
    ShardMap shardMap;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("fuseflow.migrate-on-start", () -> "true");
        registry.add("fuseflow.shard-count", () -> "256");
        registry.add("fuseflow.history.inprocess-name", () -> "fuseflow-m2-history");
        registry.add("fuseflow.matching.inprocess-name", () -> "fuseflow-m2-matching");
        registry.add("fuseflow.history.node-id", () -> "m2-test-node");
        registry.add("fuseflow.history.tick-interval", () -> "50ms");
        registry.add("fuseflow.history.renew-interval", () -> "1s");
    }

    @Test
    void workflowRunsEndToEndWithUnknownTypes() throws Exception {
        String ns = "orders-" + UUID.randomUUID().toString().substring(0, 8);
        HttpResponse<String> created =
                post(
                        "/v1/admin/namespaces",
                        Map.of("name", ns, "retentionDays", 30, "apiRateLimitRps", 200));
        assertEquals(201, created.statusCode(), created.body());

        Map<String, Object> startBody = new LinkedHashMap<>();
        startBody.put("workflowId", "order-42");
        startBody.put("workflowType", "OrderWorkflowNotRegistered");
        startBody.put("taskQueue", "orders");
        startBody.put("input", Map.of("amount", 1250, "orderId", "order-42"));
        startBody.put("requestId", "req-1");
        HttpResponse<String> start = post("/v1/namespaces/" + ns + "/executions", startBody);
        assertEquals(200, start.statusCode(), start.body());
        Map<String, Object> startResult = Json.readMap(start.body());
        String runId = Json.string(startResult, "runId");
        assertNotNull(runId);
        assertTrue(Json.boolValue(startResult, "started", false));

        // Duplicate request id returns the recorded run without a second run.
        HttpResponse<String> duplicate = post("/v1/namespaces/" + ns + "/executions", startBody);
        assertEquals(200, duplicate.statusCode(), duplicate.body());
        Map<String, Object> duplicateResult = Json.readMap(duplicate.body());
        assertEquals(runId, Json.string(duplicateResult, "runId"));
        assertFalse(Json.boolValue(duplicateResult, "started", true));

        Map<String, Object> workflowTask = pollWorkflowTask(ns, "orders");
        String taskToken = Json.requiredString(workflowTask, "taskToken");
        assertEquals(2L, Json.longValue(workflowTask, "scheduledEventId", -1));
        assertEquals(3L, Json.longValue(workflowTask, "startedEventId", -1));
        assertEquals(1, Json.intValue(workflowTask, "attempt", -1));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> history =
                (List<Map<String, Object>>) workflowTask.get("history");
        assertEquals(3, history.size());
        assertEquals("WorkflowExecutionStarted", history.get(0).get("eventType"));
        assertEquals("WorkflowTaskScheduled", history.get(1).get("eventType"));
        assertEquals("WorkflowTaskStarted", history.get(2).get("eventType"));

        Map<String, Object> activityAttributes = new LinkedHashMap<>();
        activityAttributes.put("activityId", "act-1");
        activityAttributes.put("activityType", "PaymentActivityNotRegistered");
        activityAttributes.put("input", Map.of("amount", 1250));
        Map<String, Object> scheduleCommand = new LinkedHashMap<>();
        scheduleCommand.put("commandType", "ScheduleActivityTask");
        scheduleCommand.put("attributes", activityAttributes);
        HttpResponse<String> responded =
                post(
                        "/v1/namespaces/" + ns + "/worker/workflow-tasks/respond",
                        Map.of(
                                "taskToken",
                                taskToken,
                                "identity",
                                "worker-1",
                                "commands",
                                List.of(scheduleCommand)));
        assertEquals(200, responded.statusCode(), responded.body());

        Map<String, Object> activityTask = pollActivityTask(ns, "orders");
        assertEquals("act-1", Json.string(activityTask, "activityId"));
        assertEquals("PaymentActivityNotRegistered", Json.string(activityTask, "activityType"));
        assertEquals(1, Json.intValue(activityTask, "attempt", -1));
        HttpResponse<String> activityCompleted =
                post(
                        "/v1/namespaces/" + ns + "/worker/activity-tasks/complete",
                        Map.of(
                                "taskToken",
                                Json.requiredString(activityTask, "taskToken"),
                                "result",
                                Map.of("charged", true)));
        assertEquals(200, activityCompleted.statusCode(), activityCompleted.body());

        Map<String, Object> nextWorkflowTask = pollWorkflowTask(ns, "orders");
        String nextToken = Json.requiredString(nextWorkflowTask, "taskToken");
        Map<String, Object> completeAttributes = new LinkedHashMap<>();
        completeAttributes.put("result", Map.of("status", "ok"));
        Map<String, Object> completeCommand = new LinkedHashMap<>();
        completeCommand.put("commandType", "CompleteWorkflowExecution");
        completeCommand.put("attributes", completeAttributes);
        HttpResponse<String> completed =
                post(
                        "/v1/namespaces/" + ns + "/worker/workflow-tasks/respond",
                        Map.of(
                                "taskToken",
                                nextToken,
                                "identity",
                                "worker-1",
                                "commands",
                                List.of(completeCommand)));
        assertEquals(200, completed.statusCode(), completed.body());

        Map<String, Object> description =
                Json.readMap(get("/v1/namespaces/" + ns + "/executions/order-42").body());
        assertEquals("COMPLETED", Json.string(description, "status"));
        assertEquals(runId, Json.string(description, "runId"));
        assertNotNull(description.get("closeTime"));
        assertEquals(11L, Json.longValue(description, "historyLength", -1));

        Map<String, Object> historyResponse =
                Json.readMap(
                        get("/v1/namespaces/" + ns + "/executions/order-42/history").body());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> events =
                (List<Map<String, Object>>) historyResponse.get("events");
        List<String> eventTypes =
                events.stream().map(event -> String.valueOf(event.get("eventType"))).toList();
        assertEquals(
                List.of(
                        "WorkflowExecutionStarted",
                        "WorkflowTaskScheduled",
                        "WorkflowTaskStarted",
                        "WorkflowTaskCompleted",
                        "ActivityTaskScheduled",
                        "ActivityTaskStarted",
                        "ActivityTaskCompleted",
                        "WorkflowTaskScheduled",
                        "WorkflowTaskStarted",
                        "WorkflowTaskCompleted",
                        "WorkflowExecutionCompleted"),
                eventTypes);
        assertNull(historyResponse.get("nextPageToken"));

        // Visibility is asynchronous: wait for the shard visibility task.
        List<Map<String, Object>> executions = waitForVisibility(ns, "ExecutionStatus = 'COMPLETED'");
        assertTrue(
                executions.stream().anyMatch(e -> "order-42".equals(Json.string(e, "workflowId"))));
        Map<String, Object> count =
                Json.readMap(
                        get(
                                "/v1/namespaces/"
                                        + ns
                                        + "/executions/count?query=ExecutionStatus%20%3D%20'COMPLETED'")
                                .body());
        assertEquals(1L, Json.longValue(count, "count", -1));

        Map<String, Object> taskQueue =
                Json.readMap(get("/v1/namespaces/" + ns + "/task-queues/orders").body());
        assertEquals(4, Json.intValue(taskQueue, "partitionCount", -1));
        assertEquals(0L, Json.longValue(taskQueue, "readyBacklog", -1));
        assertEquals(0L, Json.longValue(taskQueue, "dispatchedBacklog", -1));

        // Unknown workflow type is accepted and waits with a pending workflow task.
        Map<String, Object> unknownStart = new LinkedHashMap<>();
        unknownStart.put("workflowId", "unknown-type-wf");
        unknownStart.put("workflowType", "UnknownWorkflowType");
        unknownStart.put("taskQueue", "no-worker-queue");
        HttpResponse<String> unknown =
                post("/v1/namespaces/" + ns + "/executions", unknownStart);
        assertEquals(200, unknown.statusCode(), unknown.body());
        Map<String, Object> unknownDescription =
                Json.readMap(get("/v1/namespaces/" + ns + "/executions/unknown-type-wf").body());
        assertEquals("RUNNING", Json.string(unknownDescription, "status"));
        @SuppressWarnings("unchecked")
        Map<String, Object> pendingTask =
                (Map<String, Object>) unknownDescription.get("pendingWorkflowTask");
        assertNotNull(pendingTask);
        assertEquals(2L, Json.longValue(pendingTask, "scheduledEventId", -1));
        assertFalse(Json.boolValue(pendingTask, "started", true));
        Map<String, Object> noWorkerQueue = waitForReadyBacklog(ns, "no-worker-queue");
        assertEquals(1L, Json.longValue(noWorkerQueue, "readyBacklog", -1));

        // Terminate closes without a worker.
        HttpResponse<String> terminated =
                post(
                        "/v1/namespaces/" + ns + "/executions/unknown-type-wf/terminate",
                        Map.of("reason", "operator stop"));
        assertEquals(200, terminated.statusCode(), terminated.body());
        Map<String, Object> terminatedDescription =
                Json.readMap(get("/v1/namespaces/" + ns + "/executions/unknown-type-wf").body());
        assertEquals("TERMINATED", Json.string(terminatedDescription, "status"));
        Map<String, Object> terminatedHistory =
                Json.readMap(
                        get("/v1/namespaces/" + ns + "/executions/unknown-type-wf/history").body());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> terminatedEvents =
                (List<Map<String, Object>>) terminatedHistory.get("events");
        assertEquals(
                "WorkflowExecutionTerminated",
                terminatedEvents.get(terminatedEvents.size() - 1).get("eventType"));
    }

    @Test
    void freshEngineRecoversRunFromStore() throws Exception {
        String ns = "recover-" + UUID.randomUUID().toString().substring(0, 8);
        assertEquals(201, post("/v1/admin/namespaces", Map.of("name", ns)).statusCode());
        Map<String, Object> startBody = new LinkedHashMap<>();
        startBody.put("workflowId", "recover-1");
        startBody.put("workflowType", "RecoverWorkflow");
        startBody.put("taskQueue", "recover-queue");
        HttpResponse<String> start = post("/v1/namespaces/" + ns + "/executions", startBody);
        assertEquals(200, start.statusCode(), start.body());
        String runId = Json.string(Json.readMap(start.body()), "runId");

        HistoryEngine restartedEngine =
                new HistoryEngine(
                        executionStore,
                        metadataStore,
                        visibilityStore,
                        matchingStub,
                        shardMap,
                        "m2-test-node",
                        Duration.ofSeconds(20),
                        Clock.systemUTC());
        var polled =
                restartedEngine.pollWorkflowTask(
                        metadataStore.getNamespaceByName(ns).namespaceId(),
                        "recover-queue",
                        "worker-restarted",
                        Duration.ofSeconds(5));
        assertTrue(polled.isPresent());
        var task = polled.get();
        assertEquals(runId, task.runId().toString());
        assertEquals(3, task.history().size());
        restartedEngine.respondWorkflowTaskCompleted(
                task.taskToken(),
                List.of(WorkflowCommandTestHelper.complete()),
                "worker-restarted");

        Map<String, Object> description =
                Json.readMap(get("/v1/namespaces/" + ns + "/executions/recover-1").body());
        assertEquals("COMPLETED", Json.string(description, "status"));
    }

    private static final class WorkflowCommandTestHelper {
        static io.fuseflow.contracts.model.WorkflowCommand complete() {
            Map<String, Object> attributes = new LinkedHashMap<>();
            attributes.put("result", Map.of("recovered", true));
            return io.fuseflow.contracts.model.WorkflowCommand.of(
                    "CompleteWorkflowExecution", attributes);
        }
    }

    private Map<String, Object> waitForReadyBacklog(String ns, String queue) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (true) {
            Map<String, Object> body =
                    Json.readMap(get("/v1/namespaces/" + ns + "/task-queues/" + queue).body());
            if (Json.longValue(body, "readyBacklog", 0) >= 1 || System.nanoTime() >= deadline) {
                return body;
            }
            Thread.sleep(25);
        }
    }

    private List<Map<String, Object>> waitForVisibility(String ns, String query) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (true) {
            HttpResponse<String> response =
                    get(
                            "/v1/namespaces/"
                                    + ns
                                    + "/executions?query="
                                    + java.net.URLEncoder.encode(query, java.nio.charset.StandardCharsets.UTF_8));
            assertEquals(200, response.statusCode(), response.body());
            Map<String, Object> body = Json.readMap(response.body());
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> executions =
                    (List<Map<String, Object>>) body.get("executions");
            if (!executions.isEmpty() || System.nanoTime() >= deadline) {
                return executions;
            }
            Thread.sleep(50);
        }
    }

    private Map<String, Object> pollWorkflowTask(String ns, String queue) throws Exception {
        HttpResponse<String> response =
                post(
                        "/v1/namespaces/" + ns + "/worker/workflow-tasks/poll",
                        Map.of(
                                "taskQueue", queue,
                                "identity", "worker-1",
                                "timeoutMs", 3000));
        assertEquals(200, response.statusCode(), response.body());
        return Json.readMap(response.body());
    }

    private Map<String, Object> pollActivityTask(String ns, String queue) throws Exception {
        HttpResponse<String> response =
                post(
                        "/v1/namespaces/" + ns + "/worker/activity-tasks/poll",
                        Map.of(
                                "taskQueue", queue,
                                "identity", "worker-1",
                                "timeoutMs", 3000));
        assertEquals(200, response.statusCode(), response.body());
        return Json.readMap(response.body());
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, Object body) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(Json.write(body)))
                        .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
