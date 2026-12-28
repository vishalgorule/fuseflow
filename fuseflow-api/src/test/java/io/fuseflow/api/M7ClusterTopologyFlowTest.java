package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.api.v1.AddShardGroupRequest;
import io.fuseflow.api.v1.AddShardGroupResponse;
import io.fuseflow.api.v1.DescribeClusterRequest;
import io.fuseflow.api.v1.DescribeClusterResponse;
import io.fuseflow.api.v1.OperatorServiceGrpc;
import io.fuseflow.api.v1.PlanRebalanceRequest;
import io.fuseflow.api.v1.PlanRebalanceResponse;
import io.fuseflow.api.v1.ShardMoveInfo;
import io.fuseflow.api.v1.StartMoveRequest;
import io.fuseflow.api.v1.StartMoveResponse;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.postgres.PostgresMetadataStore;
import io.fuseflow.persistence.routing.ClusterBootstrap;
import io.fuseflow.persistence.routing.ExecutionGroups;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardPlacement;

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
import org.postgresql.ds.PGSimpleDataSource;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * M7 operator flow over gRPC with two real Postgres execution shard groups: add a shard group,
 * plan a rebalance, move a live shard with data, and keep the workflow readable after the flip.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m7-test",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m7-test-history",
                "fuseflow.matching.inprocess-name=fuseflow-m7-test-matching",
                "fuseflow.history.node-id=m7-test-node",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.history.shard-move.interval=50ms",
                "fuseflow.history.shard-move.safety-window=0s",
                "fuseflow.matching.node-id=m7-test-matching",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms",
                "fuseflow.placement-refresh-interval=50ms",
                "fuseflow.bootstrap-topology-on-start=false"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M7ClusterTopologyFlowTest {

    private static final String IN_PROCESS_NAME = "fuseflow-m7-test";

    @Container
    static final PostgreSQLContainer PRIMARY =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Container
    static final PostgreSQLContainer SECOND =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

    @Autowired MetadataStore metadataStore;
    @Autowired ExecutionGroups executionGroups;
    @Autowired ShardMap shardMap;

    private final HttpClient http = HttpClient.newHttpClient();
    private ManagedChannel channel;
    private OperatorServiceGrpc.OperatorServiceBlockingStub operator;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", PRIMARY::getJdbcUrl);
        registry.add("spring.datasource.username", PRIMARY::getUsername);
        registry.add("spring.datasource.password", PRIMARY::getPassword);
        registry.add(
                "fuseflow.execution.groups",
                () ->
                        "exec-1="
                                + PRIMARY.getJdbcUrl()
                                + ",exec-2="
                                + SECOND.getJdbcUrl());
        registry.add("fuseflow.migrate-on-start", () -> "true");
        registry.add("fuseflow.shard-count", () -> "256");
    }

    @BeforeEach
    void setUp() {
        channel = InProcessChannelBuilder.forName(IN_PROCESS_NAME).directExecutor().build();
        operator = OperatorServiceGrpc.newBlockingStub(channel);
        if (metadataStore.getClusterMetadata() == null) {
            Instant now = Instant.now();
            ClusterBootstrap.ensureInitialized(
                    metadataStore,
                    shardMap.shardCount(),
                    List.of(
                            new ShardGroup(
                                    "exec-1",
                                    PRIMARY.getJdbcUrl(),
                                    ShardRing.DEFAULT_WEIGHT,
                                    ShardGroup.Status.ACTIVE,
                                    now)),
                    now);
        }
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void addGroupPlanAndMoveLiveShard() throws Exception {
        String namespace = "m7-ns-" + System.nanoTime();
        Map<String, Object> nsBody = new LinkedHashMap<>();
        nsBody.put("name", namespace);
        HttpResponse<String> createdNs = post("/v1/admin/namespaces", nsBody);
        assertEquals(201, createdNs.statusCode(), createdNs.body());
        UUID namespaceId = metadataStore.getNamespaceByName(namespace).namespaceId();

        // Choose a shard that the two-group ring maps to exec-2.
        ShardRing plannedRing =
                new ShardRing(
                        List.of(
                                new ShardGroup(
                                        "exec-1",
                                        PRIMARY.getJdbcUrl(),
                                        ShardRing.DEFAULT_WEIGHT,
                                        ShardGroup.Status.ACTIVE,
                                        Instant.now()),
                                new ShardGroup(
                                        "exec-2",
                                        SECOND.getJdbcUrl(),
                                        ShardRing.DEFAULT_WEIGHT,
                                        ShardGroup.Status.ACTIVE,
                                        Instant.now())));
        int targetShard =
                plannedRing.plan(shardMap.shardCount()).entrySet().stream()
                        .filter(entry -> entry.getValue().equals("exec-2"))
                        .map(Map.Entry::getKey)
                        .sorted()
                        .findFirst()
                        .orElseThrow();
        String workflowId = workflowIdForShard(namespaceId, targetShard);

        Map<String, Object> startBody = new LinkedHashMap<>();
        startBody.put("workflowId", workflowId);
        startBody.put("workflowType", "M7MoveWorkflow");
        startBody.put("taskQueue", "m7-orders");
        startBody.put("requestId", "req-" + workflowId);
        startBody.put("input", Map.of("value", 7));
        HttpResponse<String> started = post("/v1/namespaces/" + namespace + "/executions", startBody);
        assertEquals(200, started.statusCode(), started.body());

        // The live execution and its request-id record start on exec-1.
        var exec1 = executionGroups.stores().get("exec-1");
        var exec2 = executionGroups.stores().get("exec-2");
        assertNotNull(exec1.getCurrentExecution(targetShard, namespaceId, workflowId));
        assertNotNull(metadataStore.getRequestIdRecord(namespaceId, workflowId, "req-" + workflowId));

        AddShardGroupResponse added =
                operator.addShardGroup(
                        AddShardGroupRequest.newBuilder()
                                .setGroupId("exec-2")
                                .setEndpoint(SECOND.getJdbcUrl())
                                .build());
        assertEquals(2L, added.getRingVersion());
        assertEquals(2, added.getShardGroupsCount());
        assertEquals("exec-2", added.getShardGroup().getGroupId());

        DescribeClusterResponse described = operator.describeCluster(DescribeClusterRequest.getDefaultInstance());
        assertEquals(2L, described.getRingVersion());
        assertEquals(2, described.getShardGroupsCount());
        assertEquals(256, described.getShardCount());

        PlanRebalanceResponse plan =
                operator.planRebalance(PlanRebalanceRequest.getDefaultInstance());
        assertEquals(2L, plan.getRingVersion());
        assertTrue(plan.getMovedShards() > 0);
        assertEquals(plan.getMovedShards(), plan.getShardMovesCount());
        ShardPlacement moving = metadataStore.getShardPlacement(targetShard);
        assertEquals(ShardPlacement.Status.MOVING, moving.status());
        assertEquals(2L, moving.version());

        StartMoveResponse startedMoves =
                operator.startMove(
                        StartMoveRequest.newBuilder()
                                .setShardId(targetShard)
                                .setMaxShards(1)
                                .build());
        assertEquals(1, startedMoves.getShardMovesCount());
        ShardMoveInfo first = startedMoves.getShardMoves(0);
        assertEquals(targetShard, first.getShardId());
        assertEquals("exec-1", first.getFromGroup());
        assertEquals("exec-2", first.getToGroup());

        ShardMoveInfo done = waitForTerminalMove(first.getMoveId());
        assertEquals("DONE", done.getState(), done.getError());
        ShardPlacement active = metadataStore.getShardPlacement(targetShard);
        assertEquals("exec-2", active.groupId());
        assertEquals(ShardPlacement.Status.ACTIVE, active.status());
        assertNotNull(exec2.getCurrentExecution(targetShard, namespaceId, workflowId));
        assertNull(exec1.getShardState(targetShard));
        PGSimpleDataSource secondSource = new PGSimpleDataSource();
        secondSource.setUrl(SECOND.getJdbcUrl());
        secondSource.setUser(SECOND.getUsername());
        secondSource.setPassword(SECOND.getPassword());
        assertNotNull(
                new PostgresMetadataStore(secondSource)
                        .getRequestIdRecord(namespaceId, workflowId, "req-" + workflowId));

        // Retrying the same request id after the move returns the existing run, not a new one.
        HttpResponse<String> duplicate = post("/v1/namespaces/" + namespace + "/executions", startBody);
        assertEquals(200, duplicate.statusCode(), duplicate.body());

        // The workflow remains readable through routing after the flip.
        HttpResponse<String> history =
                get("/v1/namespaces/" + namespace + "/executions/" + workflowId + "/history");
        assertEquals(200, history.statusCode(), history.body());
        assertTrue(history.body().contains("WorkflowExecutionStarted"));

        HttpResponse<String> cluster = get("/v1/admin/cluster");
        assertEquals(200, cluster.statusCode(), cluster.body());
        Map<String, Object> clusterView = Json.readMap(cluster.body());
        assertEquals(2, ((Number) clusterView.get("ringVersion")).intValue());
        assertEquals(
                targetShard,
                metadataStore.getShardPlacement(targetShard).shardId());
    }

    private String workflowIdForShard(UUID namespaceId, int shardId) {
        for (int i = 0; i < 10_000; i++) {
            String candidate = "m7-wf-" + i;
            if (shardMap.shardIdFor(namespaceId, candidate) == shardId) {
                return candidate;
            }
        }
        throw new AssertionError("No workflow id maps to shard " + shardId);
    }

    private ShardMoveInfo waitForTerminalMove(String moveId) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        ShardMoveInfo last = null;
        while (System.nanoTime() < deadline) {
            DescribeClusterResponse described =
                    operator.describeCluster(DescribeClusterRequest.getDefaultInstance());
            for (ShardMoveInfo move : described.getShardMovesList()) {
                if (move.getMoveId().equals(moveId)) {
                    last = move;
                    if (move.getState().equals("DONE") || move.getState().equals("FAILED")) {
                        return move;
                    }
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Move did not finish, last=" + last);
    }

    private HttpResponse<String> post(String path, Object body) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .timeout(Duration.ofSeconds(15))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(Json.write(body)))
                        .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .timeout(Duration.ofSeconds(15))
                        .GET()
                        .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
