package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.fuseflow.api.v1.AddSearchAttributesRequest;
import io.fuseflow.api.v1.DeprecateNamespaceRequest;
import io.fuseflow.api.v1.DescribeNamespaceRequest;
import io.fuseflow.api.v1.DescribeWorkflowExecutionRequest;
import io.fuseflow.api.v1.GetWorkflowExecutionHistoryRequest;
import io.fuseflow.api.v1.ListNamespacesRequest;
import io.fuseflow.api.v1.OperatorServiceGrpc;
import io.fuseflow.api.v1.RegisterNamespaceRequest;
import io.fuseflow.api.v1.SearchAttributeDefinition;
import io.fuseflow.api.v1.StartWorkflowExecutionRequest;
import io.fuseflow.api.v1.TerminateWorkflowExecutionRequest;
import io.fuseflow.api.v1.UpdateNamespaceRequest;
import io.fuseflow.api.v1.WorkflowExecution;
import io.fuseflow.api.v1.WorkflowServiceGrpc;
import io.fuseflow.contracts.json.Json;

import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-grpc-test",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-grpc-test-history",
                "fuseflow.matching.inprocess-name=fuseflow-grpc-test-matching"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class GrpcApiTest {

    private static final String IN_PROCESS_NAME = "fuseflow-grpc-test";

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    private ManagedChannel channel;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("fuseflow.migrate-on-start", () -> "true");
        registry.add("fuseflow.shard-count", () -> "256");
        registry.add("fuseflow.history.node-id", () -> "grpc-test-node");
        registry.add("fuseflow.matching.node-id", () -> "grpc-test-matching");
    }

    @BeforeEach
    void setUpChannel() {
        channel = InProcessChannelBuilder.forName(IN_PROCESS_NAME).directExecutor().build();
    }

    @AfterEach
    void tearDownChannel() throws InterruptedException {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void operatorNamespaceCallsWork() {
        String name = "grpc-ns-" + UUID.randomUUID().toString().substring(0, 8);
        OperatorServiceGrpc.OperatorServiceBlockingStub operator =
                OperatorServiceGrpc.newBlockingStub(channel);

        var registered =
                operator.registerNamespace(
                        RegisterNamespaceRequest.newBuilder()
                                .setName(name)
                                .setDescription("gRPC namespace")
                                .setRetentionDays(14)
                                .setApiRateLimitRps(50)
                                .setTaskQueueRateLimitOps(25)
                                .build());
        assertEquals(name, registered.getNamespace().getName());
        assertEquals("REGISTERED", registered.getNamespace().getStatus());
        assertEquals(14, registered.getNamespace().getRetentionDays());
        assertEquals(50, registered.getNamespace().getApiRateLimitRps());
        assertEquals(25, registered.getNamespace().getTaskQueueRateLimitOps());
        assertFalse(registered.getNamespace().getNamespaceId().isBlank());
        assertTrue(registered.getNamespace().getCreatedAt().getSeconds() > 0);

        var described =
                operator.describeNamespace(
                        DescribeNamespaceRequest.newBuilder().setName(name).build());
        assertEquals(
                registered.getNamespace().getNamespaceId(),
                described.getNamespace().getNamespaceId());

        var updated =
                operator.updateNamespace(
                        UpdateNamespaceRequest.newBuilder()
                                .setName(name)
                                .setDescription("updated")
                                .setRetentionDays(21)
                                .build());
        assertEquals("updated", updated.getNamespace().getDescription());
        assertEquals(21, updated.getNamespace().getRetentionDays());
        assertEquals(1, updated.getNamespace().getVersion());

        var listed = operator.listNamespaces(ListNamespacesRequest.newBuilder().build());
        assertTrue(
                listed.getNamespacesList().stream().anyMatch(ns -> name.equals(ns.getName())));

        var deprecated =
                operator.deprecateNamespace(
                        DeprecateNamespaceRequest.newBuilder().setName(name).build());
        assertEquals("DEPRECATED", deprecated.getNamespace().getStatus());

        StatusRuntimeException invalid =
                assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                operator.registerNamespace(
                                        RegisterNamespaceRequest.newBuilder()
                                                .setName("bad name!")
                                                .build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, invalid.getStatus().getCode());

        StatusRuntimeException missing =
                assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                operator.describeNamespace(
                                        DescribeNamespaceRequest.newBuilder()
                                                .setName("missing-" + name)
                                                .build()));
        assertEquals(Status.Code.NOT_FOUND, missing.getStatus().getCode());
    }

    @Test
    void workflowStartDescribeHistoryAndTerminateWork() {
        String name = "grpc-wf-" + UUID.randomUUID().toString().substring(0, 8);
        OperatorServiceGrpc.OperatorServiceBlockingStub operator =
                OperatorServiceGrpc.newBlockingStub(channel);
        operator.registerNamespace(
                RegisterNamespaceRequest.newBuilder().setName(name).build());
        operator.addSearchAttributes(
                AddSearchAttributesRequest.newBuilder()
                        .addAttributes(
                                SearchAttributeDefinition.newBuilder()
                                        .setName("team")
                                        .setType("keyword"))
                        .build());
        WorkflowServiceGrpc.WorkflowServiceBlockingStub workflow =
                WorkflowServiceGrpc.newBlockingStub(channel);

        var started =
                workflow.startWorkflowExecution(
                        StartWorkflowExecutionRequest.newBuilder()
                                .setNamespace(name)
                                .setWorkflowId("grpc-order-1")
                                .setWorkflowType("UnregisteredWorkflowType")
                                .setTaskQueue("grpc-orders")
                                .setInput(ByteString.copyFromUtf8("{\"orderId\":\"o-1\"}"))
                                .setMemo(ByteString.copyFromUtf8("{\"note\":\"grpc\"}"))
                                .setSearchAttributes(
                                        ByteString.copyFromUtf8("{\"team\":\"orders\"}"))
                                .setRequestId("grpc-req-1")
                                .build());
        assertEquals(name, started.getNamespace());
        assertEquals("grpc-order-1", started.getWorkflowId());
        assertTrue(started.getStarted());
        assertTrue(!started.getRunId().isBlank());

        var duplicate =
                workflow.startWorkflowExecution(
                        StartWorkflowExecutionRequest.newBuilder()
                                .setNamespace(name)
                                .setWorkflowId("grpc-order-1")
                                .setWorkflowType("UnregisteredWorkflowType")
                                .setTaskQueue("grpc-orders")
                                .setRequestId("grpc-req-1")
                                .build());
        assertFalse(duplicate.getStarted());
        assertEquals(started.getRunId(), duplicate.getRunId());

        var described =
                workflow.describeWorkflowExecution(
                        DescribeWorkflowExecutionRequest.newBuilder()
                                .setNamespace(name)
                                .setExecution(
                                        WorkflowExecution.newBuilder()
                                                .setWorkflowId("grpc-order-1")
                                                .setRunId(started.getRunId())
                                                .build())
                                .build());
        assertEquals(name, described.getNamespace());
        assertEquals("RUNNING", described.getStatus());
        assertEquals("UnregisteredWorkflowType", described.getWorkflowType());
        assertEquals("grpc-orders", described.getTaskQueue());
        assertEquals(2, described.getHistoryLength());
        assertEquals(
                Map.of("note", "grpc"),
                Json.readMap(described.getMemoJson().toStringUtf8()));
        assertEquals(
                Map.of("team", "orders"),
                Json.readMap(described.getSearchAttributesJson().toStringUtf8()));
        assertTrue(described.hasPendingWorkflowTask());
        assertEquals(2, described.getPendingWorkflowTask().getScheduledEventId());
        assertFalse(described.getPendingWorkflowTask().getStarted());

        var history =
                workflow.getWorkflowExecutionHistory(
                        GetWorkflowExecutionHistoryRequest.newBuilder()
                                .setNamespace(name)
                                .setExecution(
                                        WorkflowExecution.newBuilder()
                                                .setWorkflowId("grpc-order-1")
                                                .build())
                                .build());
        assertEquals(2, history.getEventsCount());
        assertEquals("WorkflowExecutionStarted", history.getEvents(0).getEventType());
        assertEquals("WorkflowTaskScheduled", history.getEvents(1).getEventType());
        assertTrue(history.getNextPageToken().isEmpty());

        workflow.terminateWorkflowExecution(
                TerminateWorkflowExecutionRequest.newBuilder()
                        .setNamespace(name)
                        .setWorkflowId("grpc-order-1")
                        .setReason("test stop")
                        .setDetails(ByteString.copyFromUtf8("{\"reason\":\"grpc\"}"))
                        .setIdentity("grpc-test")
                        .build());

        var terminated =
                workflow.describeWorkflowExecution(
                        DescribeWorkflowExecutionRequest.newBuilder()
                                .setNamespace(name)
                                .setExecution(
                                        WorkflowExecution.newBuilder()
                                                .setWorkflowId("grpc-order-1")
                                                .build())
                                .build());
        assertEquals("TERMINATED", terminated.getStatus());
        assertTrue(terminated.hasCloseTime());
        assertEquals(3, terminated.getHistoryLength());

        var terminatedHistory =
                workflow.getWorkflowExecutionHistory(
                        GetWorkflowExecutionHistoryRequest.newBuilder()
                                .setNamespace(name)
                                .setExecution(
                                        WorkflowExecution.newBuilder()
                                                .setWorkflowId("grpc-order-1")
                                                .build())
                                .build());
        assertEquals(3, terminatedHistory.getEventsCount());
        assertEquals(
                "WorkflowExecutionTerminated",
                terminatedHistory.getEvents(2).getEventType());

        StatusRuntimeException missingWorkflow =
                assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                workflow.describeWorkflowExecution(
                                        DescribeWorkflowExecutionRequest.newBuilder()
                                                .setNamespace(name)
                                                .setExecution(
                                                        WorkflowExecution.newBuilder()
                                                                .setWorkflowId("missing")
                                                                .build())
                                                .build()));
        assertEquals(Status.Code.NOT_FOUND, missingWorkflow.getStatus().getCode());

        StatusRuntimeException invalid =
                assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                workflow.startWorkflowExecution(
                                        StartWorkflowExecutionRequest.newBuilder()
                                                .setNamespace(name)
                                                .setWorkflowId("")
                                                .setWorkflowType("Type")
                                                .setTaskQueue("queue")
                                                .build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, invalid.getStatus().getCode());
    }
}
