package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.api.v1.DescribeClusterRequest;
import io.fuseflow.api.v1.GetWorkerVersioningRulesRequest;
import io.fuseflow.api.v1.OperatorServiceGrpc;
import io.fuseflow.api.v1.PollWorkflowTaskQueueRequest;
import io.fuseflow.api.v1.PollWorkflowTaskQueueResponse;
import io.fuseflow.api.v1.UpdateTaskQueueRateLimitRequest;
import io.fuseflow.api.v1.UpdateWorkerVersioningRulesRequest;
import io.fuseflow.api.v1.WorkflowServiceGrpc;
import io.fuseflow.contracts.json.Json;

import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
import java.util.concurrent.TimeUnit;

/**
 * M6 versioning coverage: assignment/ramp/redirect, build isolation, AUTO_UPGRADE, NONE, and
 * versioned no-poller alert.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m6-test",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m6-test-history",
                "fuseflow.matching.inprocess-name=fuseflow-m6-test-matching",
                "fuseflow.history.node-id=m6-test-node",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.matching.node-id=m6-test-matching",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms",
                "fuseflow.matching.alert-window=200ms",
                "fuseflow.matching.poller-active-window=5s",
                "fuseflow.matching.default-partition-count=4",
                "fuseflow.api.poll-timeout=250ms"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M6VersioningFlowTest {

    private static final String IN_PROCESS_NAME = "fuseflow-m6-test";
    private static final String NAMESPACE = "m6ns";
    private static final String QUEUE = "m6q";
    private static final int PARTITION_COUNT = 4;

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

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
    void setUp() throws Exception {
        channel = InProcessChannelBuilder.forName(IN_PROCESS_NAME).directExecutor().build();
        stub = WorkflowServiceGrpc.newBlockingStub(channel);
        HttpResponse<String> created =
                send(
                        "POST",
                        "/v1/admin/namespaces",
                        Map.of("name", NAMESPACE, "retentionDays", 30));
        assertTrue(
                created.statusCode() == 200
                        || created.statusCode() == 201
                        || created.body().contains("ALREADY_EXISTS"),
                created.body());
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void rampAssignmentIsolationRedirectAutoUpgradeAndNone() throws Exception {
        putRules(
                Map.of(
                        "mode", "PINNED",
                        "assignmentRules", java.util.List.of(Map.of("ruleId", "r1", "buildId", "old")),
                        "ramp", java.util.List.of(Map.of("buildId", "new", "percentage", 10))));

        String newWorkflow = workflowIdForRemainder(5, "ramp-new");
        String oldWorkflow = workflowIdForRemainder(50, "ramp-old");
        startWorkflow(newWorkflow, null);
        startWorkflow(oldWorkflow, null);

        assertFalse(hasTask(pollWorkflow("old", newWorkflow)));
        PollWorkflowTaskQueueResponse newTask = pollWorkflow("new", newWorkflow);
        assertTrue(hasTask(newTask), "ramp workflow for new build must go to new poller");
        assertEquals("new", newTask.getBuildId());

        assertFalse(hasTask(pollWorkflow("new", oldWorkflow)));
        PollWorkflowTaskQueueResponse oldTask = pollWorkflow("old", oldWorkflow);
        assertTrue(hasTask(oldTask), "ramp workflow for old build must go to old poller");
        assertEquals("old", oldTask.getBuildId());

        // Redirect moves an assigned workflow to the target build in the same scheduling step.
        putRules(
                Map.of(
                        "mode", "PINNED",
                        "assignmentRules", java.util.List.of(Map.of("ruleId", "r1", "buildId", "old")),
                        "redirectRules", java.util.List.of(Map.of("fromBuildId", "old", "toBuildId", "new"))));
        String redirectWorkflow = "redirect-" + System.nanoTime();
        startWorkflow(redirectWorkflow, "old");
        assertFalse(hasTask(pollWorkflow("old", redirectWorkflow)));
        PollWorkflowTaskQueueResponse redirected = pollWorkflow("new", redirectWorkflow);
        assertTrue(hasTask(redirected), "redirected task must go to the new build");
        assertEquals("new", redirected.getBuildId());

        // AUTO_UPGRADE moves an already pinned workflow to the first assignment.
        putRules(
                Map.of(
                        "mode", "AUTO_UPGRADE",
                        "assignmentRules", java.util.List.of(Map.of("ruleId", "r1", "buildId", "new"))));
        String upgradeWorkflow = "upgrade-" + System.nanoTime();
        startWorkflow(upgradeWorkflow, "old");
        assertFalse(hasTask(pollWorkflow("old", upgradeWorkflow)));
        PollWorkflowTaskQueueResponse upgraded = pollWorkflow("new", upgradeWorkflow);
        assertTrue(hasTask(upgraded));
        assertEquals("new", upgraded.getBuildId());

        // NONE ignores rules and routes to normal partitions, so unversioned pollers work.
        putRules(Map.of("mode", "NONE"));
        String noneWorkflow = "none-" + System.nanoTime();
        startWorkflow(noneWorkflow, "old");
        PollWorkflowTaskQueueResponse unversioned = pollWorkflow(null, noneWorkflow);
        assertTrue(hasTask(unversioned), "NONE mode must route to normal partitions");
    }

    @Test
    void operatorServiceVersioningRateLimitAndClusterCalls() {
        OperatorServiceGrpc.OperatorServiceBlockingStub operator =
                OperatorServiceGrpc.newBlockingStub(channel);
        String rules = "{\"mode\":\"PINNED\",\"assignmentRules\":[{\"ruleId\":\"r1\",\"buildId\":\"v1\"}]}";
        var updated =
                operator.updateWorkerVersioningRules(
                        UpdateWorkerVersioningRulesRequest.newBuilder()
                                .setNamespace(NAMESPACE)
                                .setTaskQueue("operator-queue")
                                .setVersioningJson(rules)
                                .build());
        assertTrue(updated.getVersioningJson().contains("PINNED"), updated.getVersioningJson());
        var fetched =
                operator.getWorkerVersioningRules(
                        GetWorkerVersioningRulesRequest.newBuilder()
                                .setNamespace(NAMESPACE)
                                .setTaskQueue("operator-queue")
                                .build());
        assertEquals(updated.getVersioningJson(), fetched.getVersioningJson());
        var rateLimit =
                operator.updateTaskQueueRateLimit(
                        UpdateTaskQueueRateLimitRequest.newBuilder()
                                .setNamespace(NAMESPACE)
                                .setTaskQueue("operator-queue")
                                .setRateLimitOpsPerSec(42)
                                .build());
        assertEquals(42, rateLimit.getRateLimitOpsPerSec());
        var cluster = operator.describeCluster(DescribeClusterRequest.newBuilder().build());
        assertEquals(256, cluster.getShardCount());
        assertEquals("postgres", cluster.getStoreBackend());
    }

    @Test
    void versionedBuildWithoutPollersRaisesAlert() throws Exception {
        String alertQueue = QUEUE + "-alert";
        putRules(
                alertQueue,
                Map.of(
                        "mode", "PINNED",
                        "assignmentRules", java.util.List.of(Map.of("ruleId", "r1", "buildId", "new"))));
        String workflowId = "alert-" + System.nanoTime();
        startWorkflow(alertQueue, workflowId, "new");
        Thread.sleep(350);
        HttpResponse<String> described =
                send("GET", "/v1/namespaces/" + NAMESPACE + "/task-queues/" + alertQueue, null);
        assertEquals(200, described.statusCode(), described.body());
        Map<String, Object> body = Json.readMap(described.body());
        assertTrue(Json.boolValue(body, "noPollerAlert", false));
    }

    private PollWorkflowTaskQueueResponse pollWorkflow(String buildId, String workflowId) {
        int partition = Math.floorMod(workflowId.hashCode(), PARTITION_COUNT);
        PollWorkflowTaskQueueRequest.Builder request =
                PollWorkflowTaskQueueRequest.newBuilder()
                        .setNamespace(NAMESPACE)
                        .setTaskQueue(QUEUE)
                        .setIdentity("poller-" + (buildId == null ? "none" : buildId) + "-" + partition)
                        .setPartition(partition);
        if (buildId != null) {
            request.setBuildId(buildId);
        }
        return stub.pollWorkflowTaskQueue(request.build());
    }

    private static boolean hasTask(PollWorkflowTaskQueueResponse response) {
        return response.getTaskToken() != null && !response.getTaskToken().isBlank();
    }

    private void startWorkflow(String workflowId, String buildId) throws Exception {
        startWorkflow(QUEUE, workflowId, buildId);
    }

    private void startWorkflow(String queue, String workflowId, String buildId) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workflowId", workflowId);
        body.put("workflowType", "StepWorkflow");
        body.put("taskQueue", queue);
        body.put("input", Map.of());
        if (buildId != null) {
            body.put("buildId", buildId);
        }
        HttpResponse<String> response =
                send("POST", "/v1/namespaces/" + NAMESPACE + "/executions", body);
        assertTrue(response.statusCode() == 200 || response.statusCode() == 201, response.body());
    }

    private void putRules(Map<String, Object> rules) throws Exception {
        putRules(QUEUE, rules);
    }

    private void putRules(String queue, Map<String, Object> rules) throws Exception {
        HttpResponse<String> response =
                send(
                        "PUT",
                        "/v1/namespaces/" + NAMESPACE + "/task-queues/" + queue + "/versioning-rules",
                        rules);
        assertEquals(200, response.statusCode(), response.body());
        Map<String, Object> body = Json.readMap(response.body());
        assertTrue(body.get("versioning") instanceof Map<?, ?>, response.body());
    }

    private HttpResponse<String> send(String method, String path, Object body) throws Exception {
        HttpRequest.Builder builder =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json");
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.method(method, HttpRequest.BodyPublishers.ofString(Json.write(body)));
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String workflowIdForRemainder(int target, String prefix) {
        for (int i = 0; i < 10_000; i++) {
            String candidate = prefix + "-" + i;
            if (Math.floorMod(candidate.hashCode(), 100) == target) {
                return candidate;
            }
        }
        throw new IllegalStateException("No workflow ID found");
    }
}
