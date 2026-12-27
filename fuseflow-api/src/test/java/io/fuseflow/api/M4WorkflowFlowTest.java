package io.fuseflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.fuseflow.api.v1.DeleteWorkflowExecutionRequest;
import io.fuseflow.api.v1.PollActivityTaskQueueRequest;
import io.fuseflow.api.v1.PollActivityTaskQueueResponse;
import io.fuseflow.api.v1.PollWorkflowTaskQueueRequest;
import io.fuseflow.api.v1.PollWorkflowTaskQueueResponse;
import io.fuseflow.api.v1.RecordActivityTaskHeartbeatRequest;
import io.fuseflow.api.v1.RecordActivityTaskHeartbeatResponse;
import io.fuseflow.api.v1.RespondActivityTaskCanceledRequest;
import io.fuseflow.api.v1.RespondWorkflowTaskCompletedRequest;
import io.fuseflow.api.v1.WorkerCommand;
import io.fuseflow.api.v1.WorkflowExecution;
import io.fuseflow.api.v1.WorkflowServiceGrpc;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;
import io.fuseflow.sdk.annotation.QueryMethod;
import io.fuseflow.sdk.annotation.SignalMethod;
import io.fuseflow.sdk.annotation.UpdateMethod;
import io.fuseflow.sdk.annotation.UpdateValidator;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.worker.Worker;
import io.fuseflow.sdk.workflow.ChildWorkflowOptions;
import io.fuseflow.sdk.workflow.Promise;
import io.fuseflow.sdk.workflow.TimerHandle;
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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * M4 integration coverage: timers, signals, queries, updates, cancel/terminate, cancel activity,
 * child workflows with parent close policies, continue-as-new, run timeout, markers, and search
 * attributes.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.grpc.server.inprocess.name=fuseflow-m4-test",
                "spring.grpc.server.port=0",
                "fuseflow.history.inprocess-name=fuseflow-m4-test-history",
                "fuseflow.matching.inprocess-name=fuseflow-m4-test-matching",
                "fuseflow.history.node-id=m4-test-node",
                "fuseflow.history.tick-interval=25ms",
                "fuseflow.history.renew-interval=250ms",
                "fuseflow.matching.node-id=m4-test-matching",
                "fuseflow.matching.poll-interval=10ms",
                "fuseflow.matching.tick-interval=50ms",
                "fuseflow.matching.renew-interval=200ms",
                "fuseflow.matching.alert-window=300ms",
                "fuseflow.matching.poller-active-window=5s"
        })
@Import(TestHistoryMatchingConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M4WorkflowFlowTest {

    private static final String IN_PROCESS_NAME = "fuseflow-m4-test";

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Value("${local.server.port}")
    int port;

    @Autowired TaskStore taskStore;
    @Autowired MetadataStore metadataStore;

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
        channel = InProcessChannelBuilder.forName(IN_PROCESS_NAME).directExecutor().build();
        stub = WorkflowServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        channel.shutdownNow();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }

    @WorkflowInterface
    public interface ApprovalWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);

        @SignalMethod
        void decision(Map<String, Object> input);

        @QueryMethod
        String status();
    }

    public static final class ApprovalWorkflowImpl implements ApprovalWorkflow {
        private volatile String decision = "pending";

        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext context = WorkflowContext.current();
            TimerHandle timer = context.startTimer(Duration.ofSeconds(30));
            Object signal = context.awaitSignal("decision");
            timer.cancel();
            context.upsertSearchAttributes(Map.of("Amount", 42));
            double random = context.random();
            String sideEffect = context.sideEffect(() -> "se-value");
            int version = context.getVersion("change-1", 1, 2);
            Map<String, Object> result = new LinkedHashMap<>();
            Object choice = signal instanceof Map<?, ?> map ? map.get("choice") : null;
            result.put("decision", choice);
            result.put("sideEffect", sideEffect);
            result.put("random", random);
            result.put("version", version);
            result.put("now", context.currentTime().toString());
            return result;
        }

        @Override
        public void decision(Map<String, Object> input) {
            Object value = input == null ? null : input.get("choice");
            if (value != null) {
                decision = String.valueOf(value);
            }
        }

        @Override
        public String status() {
            return "status:" + decision;
        }
    }

    @WorkflowInterface
    public interface WaitTimeoutWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class WaitTimeoutWorkflowImpl implements WaitTimeoutWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext context = WorkflowContext.current();
            context.startTimer(Duration.ofMillis(150));
            Object signal = context.awaitSignal("never");
            if (signal != null) {
                return Map.of("branch", "SIGNAL");
            }
            context.sleep(Duration.ofMillis(80));
            context.sleepUntil(context.currentTime().plusMillis(50));
            return Map.of("branch", "TIMEOUT");
        }
    }

    @WorkflowInterface
    public interface CounterWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);

        @QueryMethod
        int count();

        @UpdateMethod
        Map<String, Object> add(Map<String, Object> input);

        @UpdateValidator("add")
        boolean validateAdd(Map<String, Object> input);

        @SignalMethod
        void stop(Map<String, Object> input);
    }

    public static final class CounterWorkflowImpl implements CounterWorkflow {
        private int count;

        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext.current().awaitSignal("stop");
            return Map.of("count", count);
        }

        @Override
        public int count() {
            return count;
        }

        @Override
        public Map<String, Object> add(Map<String, Object> input) {
            Object delta = input == null ? null : input.get("delta");
            count += delta instanceof Number number ? number.intValue() : 0;
            return Map.of("count", count);
        }

        @Override
        public boolean validateAdd(Map<String, Object> input) {
            Object delta = input == null ? null : input.get("delta");
            return delta instanceof Number number && number.intValue() > 0;
        }

        @Override
        public void stop(Map<String, Object> input) {
        }
    }

    @WorkflowInterface
    public interface BlockingWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class BlockingWorkflowImpl implements BlockingWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext context = WorkflowContext.current();
            context.startTimer(Duration.ofSeconds(30));
            context.awaitSignal("go");
            if (context.isCancellationRequested()) {
                Object cleanup = context.executeActivity(UnusedActivity.class, Map.of());
                Map<String, Object> details = new LinkedHashMap<>();
                details.put("cleanup", cleanup);
                context.cancelWorkflow(details);
            }
            return Map.of("ok", true);
        }
    }

    @WorkflowInterface
    public interface DoublerWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class DoublerWorkflowImpl implements DoublerWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            int value = ((Number) request.get("value")).intValue();
            return Map.of("doubled", value * 2);
        }
    }

    @WorkflowInterface
    public interface ParentWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class ParentWorkflowImpl implements ParentWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext context = WorkflowContext.current();
            int run = ((Number) request.get("run")).intValue();
            int value = ((Number) request.get("value")).intValue();
            String parentId = String.valueOf(request.get("parentId"));
            Promise<Object> child =
                    context.startChildWorkflow(
                            DoublerWorkflowImpl.class,
                            ChildWorkflowOptions.newBuilder()
                                    .workflowId("doubler-" + parentId + "-" + run)
                                    .build(),
                            Map.of("value", value));
            Object childResult = child.get();
            if (run < 2) {
                Map<String, Object> next = new LinkedHashMap<>();
                next.put("run", 2);
                next.put("value", value);
                next.put("parentId", parentId);
                context.continueAsNew(next);
                return Map.of();
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("run", run);
            result.put("child", childResult);
            return result;
        }
    }

    @WorkflowInterface
    public interface WaitingChildWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class WaitingChildWorkflowImpl implements WaitingChildWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext context = WorkflowContext.current();
            context.awaitSignal("go");
            if (context.isCancellationRequested()) {
                context.cancelWorkflow(Map.of("canceled", true));
            }
            return Map.of("done", true);
        }
    }

    @WorkflowInterface
    public interface ParentCloseWorkflow {
        @WorkflowMethod
        Map<String, Object> run(Map<String, Object> request);
    }

    public static final class ParentCloseWorkflowImpl implements ParentCloseWorkflow {
        @Override
        public Map<String, Object> run(Map<String, Object> request) {
            WorkflowContext context = WorkflowContext.current();
            String policy = String.valueOf(request.get("policy"));
            String suffix = String.valueOf(request.get("suffix"));
            context.startChildWorkflow(
                    WaitingChildWorkflowImpl.class,
                    ChildWorkflowOptions.newBuilder()
                            .workflowId("close-child-" + suffix)
                            .parentClosePolicy(
                                    ChildWorkflowOptions.ParentClosePolicy.valueOf(policy))
                            .build(),
                    Map.of());
            context.sleep(Duration.ofMillis(300));
            return Map.of("started", true);
        }
    }

    @ActivityInterface
    public interface UnusedActivity {
        @ActivityMethod
        Map<String, Object> work(Map<String, Object> input);
    }

    public static final class UnusedActivityImpl implements UnusedActivity {
        @Override
        public Map<String, Object> work(Map<String, Object> input) {
            return Map.of("ok", true);
        }
    }

    @Test
    void timerSignalMarkersSearchAttributesAndQueriesDoNotWriteHistory() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-f6-f7")));
        Map<String, Object> badStart = new LinkedHashMap<>();
        badStart.put("workflowId", "bad-attr");
        badStart.put("workflowType", "ApprovalWorkflow");
        badStart.put("taskQueue", "orders");
        badStart.put("input", Map.of());
        badStart.put("searchAttributes", Map.of("UnknownAttrXYZ", 1));
        HttpResponse<String> rejectedStart = post("/v1/namespaces/" + ns + "/executions", badStart);
        assertEquals(400, rejectedStart.statusCode(), rejectedStart.body());

        HttpResponse<String> register =
                post(
                        "/v1/namespaces/" + ns + "/search-attributes",
                        Map.of("name", "Amount", "type", "int"));
        assertTrue(
                register.statusCode() == 200 || register.statusCode() == 201, register.body());

        String workflowId = "approval-1";
        startWorkflow(ns, workflowId, "ApprovalWorkflow", "orders", Map.of());
        Worker worker =
                newWorker(
                        ns,
                        "orders",
                        "worker-f6",
                        ApprovalWorkflowImpl.class,
                        WaitTimeoutWorkflowImpl.class,
                        CounterWorkflowImpl.class,
                        BlockingWorkflowImpl.class,
                        DoublerWorkflowImpl.class,
                        ParentWorkflowImpl.class,
                        WaitingChildWorkflowImpl.class,
                        ParentCloseWorkflowImpl.class);
        worker.start();
        try {
            waitForEvent(ns, workflowId, "TimerStarted", Duration.ofSeconds(10));
            HttpResponse<String> signal =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/signal",
                            Map.of(
                                    "signalName", "decision",
                                    "input", Map.of("choice", "approved"),
                                    "requestId", "sig-1"));
            assertEquals(200, signal.statusCode(), signal.body());
            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(15));
            Map<String, Object> result = completedResult(ns, workflowId);
            assertEquals("approved", result.get("decision"));
            assertEquals("se-value", result.get("sideEffect"));
            assertTrue(result.get("random") instanceof Number);
            assertEquals(1, ((Number) result.get("version")).intValue());

            List<Map<String, Object>> eventsBefore = history(ns, workflowId);
            assertTrue(hasEvent(eventsBefore, "WorkflowExecutionSignaled"));
            assertTrue(hasEvent(eventsBefore, "TimerCanceled"));
            assertTrue(hasEvent(eventsBefore, "MarkerRecorded"));
            assertTrue(hasEvent(eventsBefore, "UpsertWorkflowSearchAttributes"));

            Map<String, Object> strongQuery = new LinkedHashMap<>();
            strongQuery.put("queryType", "status");
            strongQuery.put("consistency", "STRONG");
            HttpResponse<String> strong =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/query",
                            strongQuery);
            assertEquals(200, strong.statusCode(), strong.body());
            assertEquals("status:approved", Json.readMap(strong.body()).get("result"));
            assertEquals(
                    eventsBefore.size(), history(ns, workflowId).size(), "Query must not write events");

            Map<String, Object> eventualQuery = new LinkedHashMap<>();
            eventualQuery.put("queryType", "status");
            eventualQuery.put("consistency", "EVENTUAL");
            HttpResponse<String> eventual =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/query",
                            eventualQuery);
            assertEquals(200, eventual.statusCode(), eventual.body());
            assertEquals("status:approved", Json.readMap(eventual.body()).get("result"));
            assertEquals(
                    eventsBefore.size(), history(ns, workflowId).size(), "Query must not write events");

            waitForVisibility(
                    ns,
                    "Amount = 42 OR WorkflowId = 'none'",
                    workflowId,
                    Duration.ofSeconds(5));

            String waitId = "wait-timeout-1";
            startWorkflow(ns, waitId, "WaitTimeoutWorkflow", "orders", Map.of());
            waitForStatus(ns, waitId, "COMPLETED", Duration.ofSeconds(15));
            Map<String, Object> waitResult = completedResult(ns, waitId);
            assertEquals("TIMEOUT", waitResult.get("branch"));
            List<Map<String, Object>> waitEvents = history(ns, waitId);
            assertTrue(
                    waitEvents.stream()
                                    .filter(e -> "TimerFired".equals(e.get("eventType")))
                                    .count()
                            >= 2);
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void updatesSupportValidatorsWaitStagesAndDuplicateIds() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-update")));
        String workflowId = "counter-1";
        startWorkflow(ns, workflowId, "CounterWorkflow", "orders", Map.of());
        Worker worker = newWorker(ns, "orders", "worker-update", CounterWorkflowImpl.class);
        worker.start();
        try {
            waitForEvent(ns, workflowId, "WorkflowTaskCompleted", Duration.ofSeconds(10));

            Map<String, Object> rejected = new LinkedHashMap<>();
            rejected.put("updateId", "u-reject");
            rejected.put("updateName", "add");
            rejected.put("input", Map.of("delta", -1));
            rejected.put("waitForStage", "COMPLETED");
            HttpResponse<String> rejectedResponse =
                    post("/v1/namespaces/" + ns + "/executions/" + workflowId + "/updates", rejected);
            assertEquals(200, rejectedResponse.statusCode(), rejectedResponse.body());
            Map<String, Object> rejectedBody = Json.readMap(rejectedResponse.body());
            assertEquals("REJECTED", rejectedBody.get("stage"));
            assertNotNull(rejectedBody.get("failure"));

            Map<String, Object> accepted = new LinkedHashMap<>();
            accepted.put("updateId", "u-1");
            accepted.put("updateName", "add");
            accepted.put("input", Map.of("delta", 5));
            accepted.put("waitForStage", "COMPLETED");
            HttpResponse<String> first =
                    post("/v1/namespaces/" + ns + "/executions/" + workflowId + "/updates", accepted);
            assertEquals(200, first.statusCode(), first.body());
            Map<String, Object> firstBody = Json.readMap(first.body());
            assertEquals("COMPLETED", firstBody.get("stage"));
            assertEquals(5, ((Map<?, ?>) firstBody.get("result")).get("count"));

            HttpResponse<String> duplicate =
                    post("/v1/namespaces/" + ns + "/executions/" + workflowId + "/updates", accepted);
            assertEquals(200, duplicate.statusCode(), duplicate.body());
            Map<String, Object> duplicateBody = Json.readMap(duplicate.body());
            assertEquals("COMPLETED", duplicateBody.get("stage"));
            assertEquals(5, ((Map<?, ?>) duplicateBody.get("result")).get("count"));

            HttpResponse<String> countResponse =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/query",
                            Map.of("queryType", "count", "consistency", "STRONG"));
            assertEquals(200, countResponse.statusCode(), countResponse.body());
            assertEquals(5, ((Number) Json.readMap(countResponse.body()).get("result")).intValue());

            Map<String, Object> acceptedStage = new LinkedHashMap<>();
            acceptedStage.put("updateId", "u-2");
            acceptedStage.put("updateName", "add");
            acceptedStage.put("input", Map.of("delta", 2));
            acceptedStage.put("waitForStage", "ACCEPTED");
            HttpResponse<String> stageResponse =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/updates",
                            acceptedStage);
            assertEquals(200, stageResponse.statusCode(), stageResponse.body());
            assertEquals("ACCEPTED", Json.readMap(stageResponse.body()).get("stage"));
            waitForQueryCount(ns, workflowId, 7, Duration.ofSeconds(5));

            HttpResponse<String> stop =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/signal",
                            Map.of("signalName", "stop", "input", Map.of()));
            assertEquals(200, stop.statusCode(), stop.body());
            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(15));
            assertEquals(7, ((Number) completedResult(ns, workflowId).get("count")).intValue());
            List<Map<String, Object>> events = history(ns, workflowId);
            assertTrue(hasEvent(events, "WorkflowExecutionUpdateAccepted"));
            assertTrue(hasEvent(events, "WorkflowExecutionUpdateCompleted"));
            assertTrue(hasEvent(events, "WorkflowExecutionUpdateRejected"));
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void cancelAndTerminateWorkflowsAndCancelActivity() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-cancel")));
        String cancelId = "cancel-1";
        String terminateId = "terminate-1";
        startWorkflow(ns, cancelId, "BlockingWorkflow", "orders", Map.of());
        startWorkflow(ns, terminateId, "BlockingWorkflow", "orders", Map.of());
        Worker worker = newWorker(ns, "orders", "worker-cancel", BlockingWorkflowImpl.class);
        worker.start();
        try {
            waitForEvent(ns, cancelId, "TimerStarted", Duration.ofSeconds(10));
            waitForEvent(ns, terminateId, "TimerStarted", Duration.ofSeconds(10));

            HttpResponse<String> cancel =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + cancelId + "/cancel",
                            Map.of("cause", "test cancel"));
            assertEquals(200, cancel.statusCode(), cancel.body());
            waitForStatus(ns, cancelId, "CANCELED", Duration.ofSeconds(10));
            List<Map<String, Object>> cancelEvents = history(ns, cancelId);
            assertTrue(hasEvent(cancelEvents, "WorkflowExecutionCancelRequested"));
            assertTrue(hasEvent(cancelEvents, "ActivityTaskCompleted"));
            assertTrue(hasEvent(cancelEvents, "WorkflowExecutionCanceled"));

            HttpResponse<String> terminate =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + terminateId + "/terminate",
                            Map.of("reason", "test terminate"));
            assertEquals(200, terminate.statusCode(), terminate.body());
            waitForStatus(ns, terminateId, "TERMINATED", Duration.ofSeconds(10));
            assertTrue(hasEvent(history(ns, terminateId), "WorkflowExecutionTerminated"));
        } finally {
            worker.shutdown();
        }

        // Cancel an activity through a workflow command, verify heartbeat reports cancel, then
        // complete the cancel through the activity cancel response.
        String manualId = "manual-cancel-activity";
        String queue = "manualq";
        startWorkflow(ns, manualId, "ManualActivityWorkflow", queue, Map.of());
        PollWorkflowTaskQueueResponse firstTask = pollWorkflow(ns, queue, "manual-setup");
        Map<String, Object> schedule = new LinkedHashMap<>();
        schedule.put("activityId", "act-1");
        schedule.put("activityType", "NeverActivity");
        schedule.put("input", Map.of());
        schedule.put("startToCloseTimeoutMs", 10_000);
        stub.respondWorkflowTaskCompleted(
                RespondWorkflowTaskCompletedRequest.newBuilder()
                        .setTaskToken(firstTask.getTaskToken())
                        .setIdentity("manual-setup")
                        .addCommands(command("ScheduleActivityTask", schedule))
                        .build());
        PollActivityTaskQueueResponse activity = pollActivity(ns, queue, "manual-act");
        long scheduledEventId = 0;
        for (var event : firstTask.getHistoryList()) {
            if ("ActivityTaskScheduled".equals(event.getEventType())) {
                scheduledEventId = event.getEventId();
            }
        }
        HttpResponse<String> wake =
                post(
                        "/v1/namespaces/" + ns + "/executions/" + manualId + "/signal",
                        Map.of("signalName", "wake", "input", Map.of()));
        assertEquals(200, wake.statusCode(), wake.body());
        PollWorkflowTaskQueueResponse cancelTask = pollWorkflow(ns, queue, "manual-cancel");
        for (var event : cancelTask.getHistoryList()) {
            if ("ActivityTaskScheduled".equals(event.getEventType())) {
                scheduledEventId = event.getEventId();
            }
        }
        assertTrue(scheduledEventId > 0);
        Map<String, Object> cancelActivity = new LinkedHashMap<>();
        cancelActivity.put("scheduledEventId", scheduledEventId);
        stub.respondWorkflowTaskCompleted(
                RespondWorkflowTaskCompletedRequest.newBuilder()
                        .setTaskToken(cancelTask.getTaskToken())
                        .setIdentity("manual-cancel")
                        .addCommands(command("RequestCancelActivityTask", cancelActivity))
                        .build());
        RecordActivityTaskHeartbeatResponse heartbeat =
                stub.recordActivityTaskHeartbeat(
                        RecordActivityTaskHeartbeatRequest.newBuilder()
                                .setTaskToken(activity.getTaskToken())
                                .build());
        assertTrue(heartbeat.getCancelRequested());
        stub.respondActivityTaskCanceled(
                RespondActivityTaskCanceledRequest.newBuilder()
                        .setTaskToken(activity.getTaskToken())
                        .setIdentity("manual-act")
                        .build());
        PollWorkflowTaskQueueResponse finalTask = pollWorkflow(ns, queue, "manual-finish");
        stub.respondWorkflowTaskCompleted(
                RespondWorkflowTaskCompletedRequest.newBuilder()
                        .setTaskToken(finalTask.getTaskToken())
                        .setIdentity("manual-finish")
                        .addCommands(
                                command(
                                        "CompleteWorkflowExecution",
                                        Map.of("result", Map.of("canceled", true))))
                        .build());
        waitForStatus(ns, manualId, "COMPLETED", Duration.ofSeconds(10));
        List<Map<String, Object>> manualEvents = history(ns, manualId);
        assertTrue(hasEvent(manualEvents, "ActivityTaskCancelRequested"));
        assertTrue(hasEvent(manualEvents, "ActivityTaskCanceled"));
    }

    @Test
    void signalWithStartStartsNewWorkflowAndSignalsRunningWorkflow() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-sws")));
        Worker worker =
                newWorker(ns, "orders", "worker-sws", BlockingWorkflowImpl.class);
        worker.start();
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("workflowType", "BlockingWorkflow");
            body.put("taskQueue", "orders");
            body.put("input", Map.of());
            body.put("signalName", "go");
            body.put("signalInput", Map.of());
            body.put("requestId", "sws-start-1");
            HttpResponse<String> started =
                    post(
                            "/v1/namespaces/" + ns + "/executions/sws-new/signal-with-start",
                            body);
            assertEquals(200, started.statusCode(), started.body());
            Map<String, Object> startedBody = Json.readMap(started.body());
            assertEquals(Boolean.TRUE, startedBody.get("started"));
            waitForStatus(ns, "sws-new", "COMPLETED", Duration.ofSeconds(15));

            startWorkflow(ns, "sws-existing", "BlockingWorkflow", "orders", Map.of());
            waitForEvent(
                    ns,
                    "sws-existing",
                    "WorkflowTaskCompleted",
                    Duration.ofSeconds(15));
            body.put("requestId", "sws-existing-1");
            HttpResponse<String> signaled =
                    post(
                            "/v1/namespaces/" + ns + "/executions/sws-existing/signal-with-start",
                            body);
            assertEquals(200, signaled.statusCode(), signaled.body());
            Map<String, Object> signaledBody = Json.readMap(signaled.body());
            assertEquals(Boolean.FALSE, signaledBody.get("started"));
            waitForStatus(ns, "sws-existing", "COMPLETED", Duration.ofSeconds(15));
            assertTrue(hasEvent(history(ns, "sws-existing"), "WorkflowExecutionSignaled"));
        } finally {
            worker.close();
        }
    }

    @Test
    void childWorkflowsContinueAsNewAndParentClosePolicies() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-child")));
        String parentId = "parent-1";
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("run", 1);
        input.put("value", 7);
        input.put("parentId", "p1");
        HttpResponse<String> start =
                post(
                        "/v1/namespaces/" + ns + "/executions",
                        Map.of(
                                "workflowId", parentId,
                                "workflowType", "ParentWorkflow",
                                "taskQueue", "orders",
                                "input", input));
        assertEquals(200, start.statusCode(), start.body());
        String oldRunId = String.valueOf(Json.readMap(start.body()).get("runId"));
        Worker worker =
                newWorker(
                        ns,
                        "orders",
                        "worker-child",
                        DoublerWorkflowImpl.class,
                        ParentWorkflowImpl.class,
                        WaitingChildWorkflowImpl.class,
                        ParentCloseWorkflowImpl.class);
        worker.start();
        try {
            waitForStatus(ns, parentId, "COMPLETED", Duration.ofSeconds(20));
            Map<String, Object> result = completedResult(ns, parentId);
            assertEquals(2, ((Number) result.get("run")).intValue());
            Map<?, ?> child = (Map<?, ?>) result.get("child");
            assertEquals(14, ((Number) child.get("doubled")).intValue());

            Map<String, Object> oldDescribe =
                    Json.readMap(
                            get("/v1/namespaces/" + ns + "/executions/" + parentId + "?runId=" + oldRunId)
                                    .body());
            assertEquals("CONTINUED_AS_NEW", oldDescribe.get("status"));
            List<Map<String, Object>> oldEvents = history(ns, parentId, oldRunId);
            assertTrue(hasEvent(oldEvents, "WorkflowExecutionContinuedAsNew"));
            waitForStatus(ns, "doubler-p1-2", "COMPLETED", Duration.ofSeconds(10));

            for (String policy : List.of("TERMINATE", "REQUEST_CANCEL", "ABANDON")) {
                String suffix = randomName(policy.toLowerCase());
                String closeParent = "parent-close-" + suffix;
                String childId = "close-child-" + suffix;
                startWorkflow(
                        ns,
                        closeParent,
                        "ParentCloseWorkflow",
                        "orders",
                        Map.of("policy", policy, "suffix", suffix));
                waitForStatus(ns, closeParent, "COMPLETED", Duration.ofSeconds(15));
                if ("ABANDON".equals(policy)) {
                    Thread.sleep(450);
                    assertEquals("RUNNING", describe(ns, childId).get("status"));
                    HttpResponse<String> stopChild =
                            post(
                                    "/v1/namespaces/" + ns + "/executions/" + childId + "/terminate",
                                    Map.of("reason", "cleanup"));
                    assertEquals(200, stopChild.statusCode(), stopChild.body());
                    waitForStatus(ns, childId, "TERMINATED", Duration.ofSeconds(10));
                } else {
                    String expected = "TERMINATE".equals(policy) ? "TERMINATED" : "CANCELED";
                    waitForStatus(ns, childId, expected, Duration.ofSeconds(10));
                }
            }
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void deleteClosedRunOnlyViaRestAndGrpc() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-delete")));
        String openId = "delete-open";
        startWorkflow(ns, openId, "BlockingWorkflow", "orders", Map.of());
        Worker worker =
                newWorker(
                        ns,
                        "orders",
                        "worker-delete",
                        BlockingWorkflowImpl.class,
                        DoublerWorkflowImpl.class);
        worker.start();
        try {
            waitForEvent(ns, openId, "TimerStarted", Duration.ofSeconds(10));
            HttpResponse<String> openDelete =
                    delete("/v1/namespaces/" + ns + "/executions/" + openId);
            assertEquals(412, openDelete.statusCode(), openDelete.body());

            startWorkflow(ns, "delete-rest", "DoublerWorkflow", "orders", Map.of("value", 3));
            startWorkflow(ns, "delete-grpc", "DoublerWorkflow", "orders", Map.of("value", 4));
            waitForStatus(ns, "delete-rest", "COMPLETED", Duration.ofSeconds(10));
            waitForStatus(ns, "delete-grpc", "COMPLETED", Duration.ofSeconds(10));

            HttpResponse<String> deletedRest =
                    delete("/v1/namespaces/" + ns + "/executions/delete-rest");
            assertEquals(204, deletedRest.statusCode(), deletedRest.body());
            assertEquals(
                    404,
                    get("/v1/namespaces/" + ns + "/executions/delete-rest").statusCode());
            assertEquals(
                    404,
                    get("/v1/namespaces/" + ns + "/executions/delete-rest/history")
                            .statusCode());
            assertEquals(
                    404,
                    delete("/v1/namespaces/" + ns + "/executions/delete-rest").statusCode());

            stub.deleteWorkflowExecution(
                    DeleteWorkflowExecutionRequest.newBuilder()
                            .setNamespace(ns)
                            .setExecution(
                                    WorkflowExecution.newBuilder()
                                            .setWorkflowId("delete-grpc")
                                            .build())
                            .build());
            assertEquals(
                    404,
                    get("/v1/namespaces/" + ns + "/executions/delete-grpc/history")
                            .statusCode());
        } finally {
            worker.shutdown();
            post("/v1/namespaces/" + ns + "/executions/" + openId + "/terminate", Map.of("reason", "cleanup"));
        }
    }

    @Test
    void historyLongPollWaitsForNewEventAndReturnsImmediatelyWhenClosed() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-history-poll")));
        String workflowId = "poll-1";
        startWorkflow(ns, workflowId, "BlockingWorkflow", "orders", Map.of());
        Worker worker = newWorker(ns, "orders", "worker-poll", BlockingWorkflowImpl.class);
        worker.start();
        try {
            waitForEvent(ns, workflowId, "TimerStarted", Duration.ofSeconds(10));
            List<Map<String, Object>> initial = history(ns, workflowId);
            long nextEventId =
                    ((Number) initial.get(initial.size() - 1).get("eventId")).longValue() + 1;
            String path =
                    "/v1/namespaces/"
                            + ns
                            + "/executions/"
                            + workflowId
                            + "/history?fromEventId="
                            + nextEventId
                            + "&waitForNewEvent=true";
            CompletableFuture<HttpResponse<String>> pending =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return get(path);
                                } catch (Exception e) {
                                    throw new CompletionException(e);
                                }
                            });
            Thread.sleep(300);
            assertFalse(pending.isDone(), "long poll returned before a new event arrived");
            HttpResponse<String> signal =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/signal",
                            Map.of("signalName", "go", "input", Map.of()));
            assertEquals(200, signal.statusCode(), signal.body());
            HttpResponse<String> response = pending.get(10, TimeUnit.SECONDS);
            assertEquals(200, response.statusCode(), response.body());
            List<?> polled = (List<?>) Json.readMap(response.body()).get("events");
            assertFalse(polled.isEmpty(), response.body());
            assertTrue(response.body().contains("WorkflowExecutionSignaled"), response.body());

            waitForStatus(ns, workflowId, "COMPLETED", Duration.ofSeconds(10));
            long started = System.nanoTime();
            HttpResponse<String> closed =
                    get(
                            "/v1/namespaces/"
                                    + ns
                                    + "/executions/"
                                    + workflowId
                                    + "/history?fromEventId=9999&waitForNewEvent=true");
            assertEquals(200, closed.statusCode(), closed.body());
            assertTrue(
                    ((List<?>) Json.readMap(closed.body()).get("events")).isEmpty(),
                    closed.body());
            assertTrue(
                    Duration.ofNanos(System.nanoTime() - started).toMillis() < 2_000,
                    "closed run long poll did not return immediately");
        } finally {
            worker.shutdown();
        }
    }

    @Test
    void runTimeoutClosesWorkflowAsTimedOut() throws Exception {
        String ns = newNamespace(Map.of("name", randomName("m4-runtimeout")));
        String workflowId = "timeout-1";
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workflowId", workflowId);
        body.put("workflowType", "BlockingWorkflow");
        body.put("taskQueue", "orders");
        body.put("input", Map.of());
        body.put("workflowRunTimeoutMs", 400);
        HttpResponse<String> start = post("/v1/namespaces/" + ns + "/executions", body);
        assertEquals(200, start.statusCode(), start.body());
        Worker worker = newWorker(ns, "orders", "worker-timeout", BlockingWorkflowImpl.class);
        worker.start();
        try {
            waitForStatus(ns, workflowId, "TIMED_OUT", Duration.ofSeconds(10));
            assertTrue(hasEvent(history(ns, workflowId), "WorkflowExecutionTimedOut"));
        } finally {
            worker.shutdown();
        }
    }

    private Worker newWorker(
            String ns, String queue, String identity, Class<?>... workflowClasses) {
        Worker.Builder builder =
                Worker.newBuilder()
                        .channel(channel)
                        .namespace(ns)
                        .taskQueue(queue)
                        .identity(identity)
                        .stickyScheduleToStartTimeout(Duration.ofSeconds(5))
                        .maxWorkflowTaskConcurrency(4)
                        .maxActivityConcurrency(8)
                        .activityPollers(4)
                        .maxCachedWorkflows(64)
                        .shutdownTimeout(Duration.ofMillis(500));
        for (Class<?> workflowClass : workflowClasses) {
            builder.addWorkflow(workflowClass);
        }
        builder.addActivity(UnusedActivityImpl.class);
        return builder.build();
    }

    private PollWorkflowTaskQueueResponse pollWorkflow(String ns, String queue, String identity) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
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
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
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

    private static WorkerCommand command(String type, Map<String, Object> attributes) {
        return WorkerCommand.newBuilder()
                .setCommandType(type)
                .setAttributes(ByteString.copyFromUtf8(Json.write(attributes)))
                .build();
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

    private void waitForEvent(
            String ns, String workflowId, String eventType, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (hasEvent(history(ns, workflowId), eventType)) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError(
                "Workflow " + workflowId + " did not record event " + eventType);
    }

    private void waitForQueryCount(String ns, String workflowId, int expected, Duration timeout)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        int last = -1;
        while (System.nanoTime() < deadline) {
            HttpResponse<String> response =
                    post(
                            "/v1/namespaces/" + ns + "/executions/" + workflowId + "/query",
                            Map.of("queryType", "count", "consistency", "STRONG"));
            if (response.statusCode() == 200) {
                Object value = Json.readMap(response.body()).get("result");
                if (value instanceof Number number) {
                    last = number.intValue();
                    if (last == expected) {
                        return;
                    }
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Query count did not reach " + expected + ", last=" + last);
    }

    private void waitForVisibility(
            String ns, String query, String workflowId, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        String encoded = java.net.URLEncoder.encode(query, java.nio.charset.StandardCharsets.UTF_8);
        while (System.nanoTime() < deadline) {
            HttpResponse<String> response =
                    get("/v1/namespaces/" + ns + "/executions?query=" + encoded);
            if (response.statusCode() == 200) {
                Map<String, Object> body = Json.readMap(response.body());
                Object executions = body.get("executions");
                if (executions instanceof List<?> list) {
                    for (Object item : list) {
                        if (item instanceof Map<?, ?> map
                                && workflowId.equals(map.get("workflowId"))) {
                            return;
                        }
                    }
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Visibility query did not find " + workflowId + ": " + query);
    }

    private Map<String, Object> describe(String ns, String workflowId) throws Exception {
        HttpResponse<String> response =
                get("/v1/namespaces/" + ns + "/executions/" + workflowId);
        assertEquals(200, response.statusCode(), response.body());
        return Json.readMap(response.body());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> history(String ns, String workflowId) throws Exception {
        return history(ns, workflowId, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> history(String ns, String workflowId, String runId)
            throws Exception {
        String path = "/v1/namespaces/" + ns + "/executions/" + workflowId + "/history";
        if (runId != null) {
            path = path + "?runId=" + runId;
        }
        HttpResponse<String> response = get(path);
        assertEquals(200, response.statusCode(), response.body());
        Map<String, Object> body = Json.readMap(response.body());
        return (List<Map<String, Object>>) body.get("events");
    }

    private Map<String, Object> completedResult(String ns, String workflowId) throws Exception {
        List<Map<String, Object>> events = history(ns, workflowId);
        for (int i = events.size() - 1; i >= 0; i--) {
            if ("WorkflowExecutionCompleted".equals(events.get(i).get("eventType"))) {
                Object result = eventData(events.get(i)).get("result");
                if (result instanceof Map<?, ?> map) {
                    Map<String, Object> copy = new LinkedHashMap<>();
                    for (Map.Entry<?, ?> entry : map.entrySet()) {
                        copy.put(String.valueOf(entry.getKey()), entry.getValue());
                    }
                    return copy;
                }
                return Json.readMap(String.valueOf(result));
            }
        }
        throw new AssertionError("No WorkflowExecutionCompleted event for " + workflowId);
    }

    private static boolean hasEvent(List<Map<String, Object>> events, String eventType) {
        for (Map<String, Object> event : events) {
            if (eventType.equals(event.get("eventType"))) {
                return true;
            }
        }
        return false;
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

    private HttpResponse<String> delete(String path) throws Exception {
        HttpRequest request =
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .DELETE()
                        .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String randomName(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }
}
