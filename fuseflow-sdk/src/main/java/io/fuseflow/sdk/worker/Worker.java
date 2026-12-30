package io.fuseflow.sdk.worker;

import com.google.protobuf.ByteString;
import io.fuseflow.api.v1.DescribeTaskQueueRequest;
import io.fuseflow.api.v1.DescribeTaskQueueResponse;
import io.fuseflow.api.v1.GetWorkflowTaskHistoryRequest;
import io.fuseflow.api.v1.HistoryChunk;
import io.fuseflow.api.v1.HistoryEvent;
import io.fuseflow.api.v1.PollActivityTaskQueueRequest;
import io.fuseflow.api.v1.PollActivityTaskQueueResponse;
import io.fuseflow.api.v1.PollWorkflowTaskQueueRequest;
import io.fuseflow.api.v1.PollWorkflowTaskQueueResponse;
import io.fuseflow.api.v1.QueryTask;
import io.fuseflow.api.v1.RespondQueryTaskCompletedRequest;
import io.fuseflow.api.v1.RecordActivityTaskHeartbeatRequest;
import io.fuseflow.api.v1.RecordActivityTaskHeartbeatResponse;
import io.fuseflow.api.v1.RespondActivityTaskCanceledByIdRequest;
import io.fuseflow.api.v1.RespondActivityTaskCanceledRequest;
import io.fuseflow.api.v1.RespondActivityTaskCompletedByIdRequest;
import io.fuseflow.api.v1.RespondActivityTaskCompletedRequest;
import io.fuseflow.api.v1.RespondActivityTaskFailedByIdRequest;
import io.fuseflow.api.v1.RespondActivityTaskFailedRequest;
import io.fuseflow.api.v1.RespondWorkflowTaskCompletedRequest;
import io.fuseflow.api.v1.RespondWorkflowTaskFailedRequest;
import io.fuseflow.api.v1.StickyAttributes;
import io.fuseflow.api.v1.WorkerCommand;
import io.fuseflow.api.v1.WorkflowServiceGrpc;
import io.fuseflow.contracts.model.WorkerVersioningRules;
import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.replay.ActivityFailureException;
import io.fuseflow.sdk.replay.JsonSupport;
import io.fuseflow.sdk.replay.NonDeterminismException;
import io.fuseflow.sdk.replay.ReplayCommand;
import io.fuseflow.sdk.replay.ReplayEvent;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Java worker that polls the API service over gRPC. It opens one workflow poller per partition, one
 * sticky poller, and activity pollers. Sticky execution keeps live workflow state in an LRU cache
 * and applies only delta history events. On a cache miss the worker returns STICKY_STATE_MISSING so
 * history falls back to a full-history task on the normal queue.
 */
public final class Worker implements AutoCloseable {

    private static final Logger log = Logger.getLogger(Worker.class.getName());
    private static final long POLL_DEADLINE_SECONDS = 22;

    private final String endpoint;
    private final ManagedChannel providedChannel;
    private final String namespace;
    private final String apiKey;
    private final String taskQueue;
    private final String identity;
    private final String buildId;
    private final boolean stickyEnabled;
    private final long stickyScheduleToStartTimeoutMs;
    private final int maxWorkflowTaskConcurrency;
    private final int maxActivityConcurrency;
    private final int activityPollers;
    private final int maxCachedWorkflows;
    private final Duration shutdownTimeout;
    private final Map<String, Class<?>> workflows;
    private final Map<String, ActivityRegistration> activities;
    private final WorkflowStateCache cache;

    private final ExecutorService pollers =
            Executors.newCachedThreadPool(daemonFactory("fuseflow-worker-poller-"));
    private ExecutorService workflowPool;
    private ExecutorService activityPool;
    private ManagedChannel ownedChannel;
    private WorkflowServiceGrpc.WorkflowServiceBlockingStub stub;
    private int partitionCount = 1;
    private boolean pollersStarted;
    private volatile boolean running;
    private boolean started;

    private Worker(Builder builder) {
        this.endpoint = builder.endpoint;
        this.providedChannel = builder.channel;
        this.namespace = builder.namespace;
        this.apiKey = builder.apiKey;
        this.taskQueue = builder.taskQueue;
        this.identity = builder.identity;
        this.buildId = builder.buildId;
        this.stickyEnabled = builder.stickyEnabled;
        this.stickyScheduleToStartTimeoutMs = builder.stickyScheduleToStartTimeoutMs;
        this.maxWorkflowTaskConcurrency = Math.max(1, builder.maxWorkflowTaskConcurrency);
        this.maxActivityConcurrency = Math.max(1, builder.maxActivityConcurrency);
        this.activityPollers = Math.max(1, builder.activityPollers);
        this.maxCachedWorkflows = Math.max(1, builder.maxCachedWorkflows);
        this.shutdownTimeout = builder.shutdownTimeout;
        this.workflows = new LinkedHashMap<>();
        for (Class<?> workflow : builder.workflowClasses) {
            this.workflows.put(workflowTypeName(workflow), workflow);
        }
        this.activities = new LinkedHashMap<>();
        for (Class<?> activity : builder.activityClasses) {
            ActivityRegistration registration = registerActivity(activity);
            this.activities.put(registration.typeName, registration);
        }
        for (Object activity : builder.activityInstances) {
            ActivityRegistration registration = registerActivity(activity);
            this.activities.put(registration.typeName, registration);
        }
        this.cache = new WorkflowStateCache(maxCachedWorkflows);
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public synchronized void start() {
        if (started) {
            return;
        }
        if (namespace == null || namespace.isBlank()) {
            throw new IllegalStateException("namespace is required");
        }
        if (taskQueue == null || taskQueue.isBlank()) {
            throw new IllegalStateException("taskQueue is required");
        }
        if (providedChannel == null && (endpoint == null || endpoint.isBlank())) {
            throw new IllegalStateException("endpoint is required");
        }
        if (providedChannel != null) {
            this.ownedChannel = null;
            this.stub = WorkflowServiceGrpc.newBlockingStub(providedChannel);
        } else {
            this.ownedChannel = buildChannel(endpoint);
            this.stub = WorkflowServiceGrpc.newBlockingStub(ownedChannel);
        }
        if (apiKey != null && !apiKey.isBlank()) {
            Metadata metadata = new Metadata();
            metadata.put(
                    Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER),
                    "Bearer " + apiKey);
            this.stub =
                    this.stub.withInterceptors(
                            MetadataUtils.newAttachHeadersInterceptor(metadata));
        }
        DescribeTaskQueueResponse description = describeQueue();
        validateVersioningRules(description);
        this.workflowPool =
                Executors.newFixedThreadPool(
                        maxWorkflowTaskConcurrency, daemonFactory("fuseflow-worker-wf-"));
        this.activityPool =
                Executors.newFixedThreadPool(
                        maxActivityConcurrency, daemonFactory("fuseflow-worker-act-"));
        running = true;
        started = true;
        if (description.getPartitionCount() > 0) {
            startPollers(description.getPartitionCount());
        } else {
            // The namespace or queue may not exist yet. Wait for real queue metadata so each
            // poller uses the queue's partition count instead of a single fallback partition.
            pollers.submit(this::resolveQueueAndStartPollers);
        }
    }

    private void validateVersioningRules(DescribeTaskQueueResponse description) {
        try {
            WorkerVersioningRules rules =
                    WorkerVersioningRules.parse(
                            description.getVersioningJson().isBlank()
                                    ? null
                                    : description.getVersioningJson());
            if (rules.enabled() && (buildId == null || buildId.isBlank())) {
                throw new IllegalStateException(
                        "buildId is required when task queue has versioning rules");
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("Stored versioning rules are invalid", e);
        }
    }

    private void resolveQueueAndStartPollers() {
        while (running && !pollersStarted) {
            try {
                DescribeTaskQueueResponse description = describeQueue();
                if (description.getPartitionCount() > 0) {
                    validateVersioningRules(description);
                    startPollers(description.getPartitionCount());
                    return;
                }
            } catch (RuntimeException e) {
                if (!running) {
                    return;
                }
                log.log(Level.WARNING, "Task queue description failed", e);
            }
            sleepQuietly(200);
        }
    }

    private synchronized void startPollers(int partitions) {
        if (!running || pollersStarted) {
            return;
        }
        this.partitionCount = Math.max(1, partitions);
        this.pollersStarted = true;
        int workflowPollers = Math.max(1, partitionCount);
        for (int partition = 0; partition < workflowPollers; partition++) {
            int pinnedPartition = partition;
            pollers.submit(() -> pollWorkflowLoop(pinnedPartition));
        }
        if (stickyEnabled) {
            pollers.submit(this::pollStickyLoop);
        }
        int activityPollerCount = Math.max(activityPollers, partitionCount);
        for (int index = 0; index < activityPollerCount; index++) {
            int pollerIndex = index;
            pollers.submit(() -> pollActivityLoop(pollerIndex));
        }
    }

    public synchronized void shutdown() {
        if (!started) {
            return;
        }
        running = false;
        started = false;
        pollers.shutdown();
        try {
            pollers.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (workflowPool != null) {
            workflowPool.shutdown();
        }
        if (activityPool != null) {
            activityPool.shutdown();
        }
        long deadline =
                System.nanoTime() + Math.max(0, shutdownTimeout.toMillis()) * 1_000_000L;
        try {
            if (workflowPool != null) {
                workflowPool.awaitTermination(
                        Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
            if (activityPool != null) {
                activityPool.awaitTermination(
                        Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (workflowPool != null) {
            workflowPool.shutdownNow();
        }
        if (activityPool != null) {
            activityPool.shutdownNow();
        }
        cache.closeAll();
        if (ownedChannel != null) {
            ownedChannel.shutdownNow();
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    public boolean isRunning() {
        return running;
    }

    public String identity() {
        return identity;
    }

    public String stickyQueueName() {
        return taskQueue + ":" + identity;
    }

    public int partitionCount() {
        return partitionCount;
    }

    /** Async completion by workflow ID and activity ID through the ById RPC. */
    public void completeActivityById(
            String workflowId, String runId, String activityId, Object result) {
        RespondActivityTaskCompletedByIdRequest.Builder request =
                RespondActivityTaskCompletedByIdRequest.newBuilder()
                        .setNamespace(namespace)
                        .setWorkflowId(workflowId)
                        .setActivityId(activityId);
        if (runId != null && !runId.isBlank()) {
            request.setRunId(runId);
        }
        if (result != null) {
            request.setResult(jsonBytes(result));
        }
        stub.respondActivityTaskCompletedById(request.build());
    }

    public void failActivityById(
            String workflowId, String runId, String activityId, Object failure) {
        RespondActivityTaskFailedByIdRequest.Builder request =
                RespondActivityTaskFailedByIdRequest.newBuilder()
                        .setNamespace(namespace)
                        .setWorkflowId(workflowId)
                        .setActivityId(activityId)
                        .setIdentity(identity);
        if (runId != null && !runId.isBlank()) {
            request.setRunId(runId);
        }
        if (failure != null) {
            request.setFailure(jsonBytes(failure));
        }
        stub.respondActivityTaskFailedById(request.build());
    }

    public void cancelActivityById(
            String workflowId, String runId, String activityId, Object details) {
        RespondActivityTaskCanceledByIdRequest.Builder request =
                RespondActivityTaskCanceledByIdRequest.newBuilder()
                        .setNamespace(namespace)
                        .setWorkflowId(workflowId)
                        .setActivityId(activityId)
                        .setIdentity(identity);
        if (runId != null && !runId.isBlank()) {
            request.setRunId(runId);
        }
        if (details != null) {
            request.setDetails(jsonBytes(details));
        }
        stub.respondActivityTaskCanceledById(request.build());
    }

    boolean recordHeartbeat(String taskToken, Object details) {
        RecordActivityTaskHeartbeatRequest.Builder request =
                RecordActivityTaskHeartbeatRequest.newBuilder().setTaskToken(taskToken);
        if (details != null) {
            request.setDetails(jsonBytes(details));
        }
        RecordActivityTaskHeartbeatResponse response =
                stub.recordActivityTaskHeartbeat(request.build());
        return response.getCancelRequested();
    }

    private DescribeTaskQueueResponse describeQueue() {
        try {
            return stub.withDeadlineAfter(10, TimeUnit.SECONDS)
                    .describeTaskQueue(
                            DescribeTaskQueueRequest.newBuilder()
                                    .setNamespace(namespace)
                                    .setTaskQueue(taskQueue)
                                    .build());
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == io.grpc.Status.Code.NOT_FOUND) {
                return DescribeTaskQueueResponse.getDefaultInstance();
            }
            throw e;
        }
    }

    private void pollWorkflowLoop(int partition) {
        log.fine(
                "Starting workflow poller: queue="
                        + taskQueue
                        + " partition="
                        + partition
                        + " identity="
                        + identity);
        while (running) {
            try {
                PollWorkflowTaskQueueRequest.Builder request =
                        PollWorkflowTaskQueueRequest.newBuilder()
                                .setNamespace(namespace)
                                .setTaskQueue(taskQueue)
                                .setIdentity(identity)
                                .setPartition(partition);
                if (buildId != null && !buildId.isBlank()) {
                    request.setBuildId(buildId);
                }
                PollWorkflowTaskQueueResponse response =
                        stub.withDeadlineAfter(POLL_DEADLINE_SECONDS, TimeUnit.SECONDS)
                                .pollWorkflowTaskQueue(request.build());
                dispatchWorkflowTask(response);
            } catch (StatusRuntimeException e) {
                if (!running) {
                    return;
                }
                if (e.getStatus().getCode() == io.grpc.Status.Code.DEADLINE_EXCEEDED
                        || e.getStatus().getCode() == io.grpc.Status.Code.UNAVAILABLE
                        || e.getStatus().getCode() == io.grpc.Status.Code.CANCELLED) {
                    sleepQuietly(100);
                } else {
                    log.warning("Workflow poll failed: " + e.getStatus());
                    sleepQuietly(200);
                }
            } catch (RuntimeException e) {
                if (!running) {
                    return;
                }
                log.log(Level.WARNING, "Workflow poll failed", e);
                sleepQuietly(200);
            }
        }
    }

    private void pollStickyLoop() {
        String stickyQueue = stickyQueueName();
        log.fine("Starting sticky poller: stickyQueue=" + stickyQueue);
        while (running) {
            try {
                PollWorkflowTaskQueueRequest.Builder requestBuilder =
                        PollWorkflowTaskQueueRequest.newBuilder()
                                .setNamespace(namespace)
                                .setTaskQueue(taskQueue)
                                .setIdentity(identity)
                                .setStickyAttributes(
                                        StickyAttributes.newBuilder()
                                                .setTaskQueue(stickyQueue)
                                                .setScheduleToStartTimeoutMs(
                                                        stickyScheduleToStartTimeoutMs)
                                                .build());
                if (buildId != null && !buildId.isBlank()) {
                    requestBuilder.setBuildId(buildId);
                }
                PollWorkflowTaskQueueRequest request = requestBuilder.build();
                PollWorkflowTaskQueueResponse response =
                        stub.withDeadlineAfter(POLL_DEADLINE_SECONDS, TimeUnit.SECONDS)
                                .pollWorkflowTaskQueue(request);
                dispatchWorkflowTask(response);
            } catch (StatusRuntimeException e) {
                if (!running) {
                    return;
                }
                if (e.getStatus().getCode() == io.grpc.Status.Code.DEADLINE_EXCEEDED
                        || e.getStatus().getCode() == io.grpc.Status.Code.UNAVAILABLE
                        || e.getStatus().getCode() == io.grpc.Status.Code.CANCELLED) {
                    sleepQuietly(100);
                } else {
                    log.warning("Sticky poll failed: " + e.getStatus());
                    sleepQuietly(200);
                }
            } catch (RuntimeException e) {
                if (!running) {
                    return;
                }
                log.log(Level.WARNING, "Sticky poll failed", e);
                sleepQuietly(200);
            }
        }
    }

    private void pollActivityLoop(int pollerIndex) {
        while (running) {
            try {
                PollActivityTaskQueueRequest.Builder requestBuilder =
                        PollActivityTaskQueueRequest.newBuilder()
                                .setNamespace(namespace)
                                .setTaskQueue(taskQueue)
                                .setIdentity(identity)
                                .setPartition(pollerIndex % Math.max(1, partitionCount));
                if (buildId != null && !buildId.isBlank()) {
                    requestBuilder.setBuildId(buildId);
                }
                PollActivityTaskQueueRequest request = requestBuilder.build();
                PollActivityTaskQueueResponse response =
                        stub.withDeadlineAfter(POLL_DEADLINE_SECONDS, TimeUnit.SECONDS)
                                .pollActivityTaskQueue(request);
                if (!response.getTaskToken().isEmpty()) {
                    dispatchActivityTask(response);
                }
            } catch (StatusRuntimeException e) {
                if (!running) {
                    return;
                }
                if (e.getStatus().getCode() == io.grpc.Status.Code.DEADLINE_EXCEEDED
                        || e.getStatus().getCode() == io.grpc.Status.Code.UNAVAILABLE
                        || e.getStatus().getCode() == io.grpc.Status.Code.CANCELLED) {
                    sleepQuietly(100);
                } else {
                    log.warning("Activity poll failed: " + e.getStatus());
                    sleepQuietly(200);
                }
            } catch (RuntimeException e) {
                if (!running) {
                    return;
                }
                log.log(Level.WARNING, "Activity poll failed", e);
                sleepQuietly(200);
            }
        }
    }

    private void dispatchWorkflowTask(PollWorkflowTaskQueueResponse response) {
        if (running) {
            try {
                if (response.hasQuery()) {
                    workflowPool.submit(() -> handleQueryTask(response));
                } else if (!response.getTaskToken().isEmpty()) {
                    workflowPool.submit(() -> handleWorkflowTask(response));
                }
                return;
            } catch (RejectedExecutionException ignored) {
                // The worker stopped between the poll and the submit.
            }
        }
        abandonWorkflowTask(response);
    }

    private void abandonWorkflowTask(PollWorkflowTaskQueueResponse response) {
        if (response.getTaskToken().isEmpty()) {
            return;
        }
        try {
            stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                    .respondWorkflowTaskFailed(
                            RespondWorkflowTaskFailedRequest.newBuilder()
                                    .setTaskToken(response.getTaskToken())
                                    .setCause("WORKER_SHUTDOWN")
                                    .setFailure(jsonBytes(Map.of("message", "Worker shutting down")))
                                    .setIdentity(identity)
                                    .build());
        } catch (RuntimeException ignored) {
            // The task lease expires on the server if the failure response cannot be sent.
        }
    }

    private void dispatchActivityTask(PollActivityTaskQueueResponse response) {
        if (running) {
            try {
                activityPool.submit(() -> handleActivityTask(response));
                return;
            } catch (RejectedExecutionException ignored) {
                // The worker stopped between the poll and the submit.
            }
        }
        try {
            stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                    .respondActivityTaskFailed(
                            RespondActivityTaskFailedRequest.newBuilder()
                                    .setTaskToken(response.getTaskToken())
                                    .setFailure(
                                            jsonBytes(
                                                    Map.of(
                                                            "errorType", "WorkerShutdown",
                                                            "message", "Worker shutting down")))
                                    .setIdentity(identity)
                                    .build());
        } catch (RuntimeException ignored) {
            // The task lease expires on the server if the failure response cannot be sent.
        }
    }

    private void handleWorkflowTask(PollWorkflowTaskQueueResponse response) {
        if (response.hasQuery()) {
            handleQueryTask(response);
            return;
        }
        String taskToken = response.getTaskToken();
        UUID runId = UUID.fromString(response.getWorkflowExecution().getRunId());
        boolean sticky = response.getWorkflowTask().getSticky();
        String failureCause = null;
        Map<String, Object> failure = null;
        List<ReplayCommand> commands = List.of();
        List<ReplayCommand> updateCommands = List.of();
        boolean terminal = false;
        try {
            List<ReplayEvent> events = new ArrayList<>();
            for (HistoryEvent event : response.getHistoryList()) {
                events.add(toReplayEvent(event));
            }
            String pageToken = response.getNextPageToken();
            while (pageToken != null && !pageToken.isEmpty()) {
                GetWorkflowTaskHistoryRequest historyRequest =
                        GetWorkflowTaskHistoryRequest.newBuilder()
                                .setTaskToken(taskToken)
                                .setNextPageToken(pageToken)
                                .build();
                Iterator<HistoryChunk> chunks =
                        stub.withDeadlineAfter(30, TimeUnit.SECONDS)
                                .getWorkflowTaskHistory(historyRequest);
                String lastNext = "";
                while (chunks.hasNext()) {
                    HistoryChunk chunk = chunks.next();
                    for (HistoryEvent event : chunk.getEventsList()) {
                        events.add(toReplayEvent(event));
                    }
                    lastNext = chunk.getNextPageToken();
                }
                if (lastNext.isEmpty() || lastNext.equals(pageToken)) {
                    break;
                }
                pageToken = lastNext;
            }
            if (sticky) {
                LiveWorkflow cached = cache.get(runId);
                if (cached == null || !cached.workflowType().equals(response.getWorkflowType())) {
                    if (cached != null) {
                        cache.remove(runId);
                    }
                    failureCause = "STICKY_STATE_MISSING";
                    failure = Map.of("message", "Worker has no cached state for sticky task");
                } else {
                    commands = cached.resumeWithDelta(events);
                    updateCommands = processPendingUpdates(cached, response.getPendingUpdatesList());
                    terminal = cached.isTerminal();
                    if (terminal) {
                        cache.remove(runId);
                    }
                }
            } else {
                Class<?> workflowClass = workflows.get(response.getWorkflowType());
                if (workflowClass == null) {
                    failureCause = "UNHANDLED_FAILURE";
                    failure =
                            Map.of(
                                    "errorType",
                                    "UnknownWorkflowType",
                                    "message",
                                    "Unknown workflow type: " + response.getWorkflowType());
                } else {
                    cache.remove(runId);
                    LiveWorkflow live =
                            new LiveWorkflow(
                                    runId,
                                    response.getWorkflowExecution().getWorkflowId(),
                                    response.getWorkflowType(),
                                    workflowClass,
                                    events);
                    commands = live.startTask();
                    updateCommands = processPendingUpdates(live, response.getPendingUpdatesList());
                    terminal = live.isTerminal();
                    if (!terminal) {
                        cache.put(runId, live);
                    }
                }
            }
        } catch (NonDeterminismException e) {
            failureCause = "NONDETERMINISM";
            failure = failureData(e);
            cache.remove(runId);
        } catch (RuntimeException e) {
            if (!isStaleToken(e)) {
                log.log(Level.WARNING, "Workflow task failed on worker: runId=" + runId, e);
            }
            failureCause = "UNHANDLED_FAILURE";
            failure = failureData(e);
        }
        try {
            if (failureCause != null) {
                RespondWorkflowTaskFailedRequest failedRequest =
                        RespondWorkflowTaskFailedRequest.newBuilder()
                                .setTaskToken(taskToken)
                                .setCause(failureCause)
                                .setFailure(jsonBytes(failure))
                                .setIdentity(identity)
                                .build();
                retryTransient(() -> stub.respondWorkflowTaskFailed(failedRequest));
            } else {
                RespondWorkflowTaskCompletedRequest.Builder request =
                        RespondWorkflowTaskCompletedRequest.newBuilder()
                                .setTaskToken(taskToken)
                                .setIdentity(identity);
                List<ReplayCommand> allCommands = new ArrayList<>(updateCommands);
                allCommands.addAll(commands);
                for (ReplayCommand command : allCommands) {
                    request.addCommands(
                            WorkerCommand.newBuilder()
                                    .setCommandType(command.commandType())
                                    .setAttributes(jsonBytes(command.attributes()))
                                    .build());
                }
                if (stickyEnabled && !terminal) {
                    request.setStickyAttributes(
                            StickyAttributes.newBuilder()
                                    .setTaskQueue(stickyQueueName())
                                    .setScheduleToStartTimeoutMs(stickyScheduleToStartTimeoutMs)
                                    .build());
                }
                RespondWorkflowTaskCompletedRequest completedRequest = request.build();
                retryTransient(() -> stub.respondWorkflowTaskCompleted(completedRequest));
            }
        } catch (RuntimeException e) {
            if (!isStaleToken(e) && running) {
                log.log(Level.WARNING, "Failed to respond to workflow task: runId=" + runId, e);
            }
        }
    }

    private List<ReplayCommand> processPendingUpdates(
            LiveWorkflow live, List<io.fuseflow.api.v1.PendingUpdate> pendingUpdates) {
        if (pendingUpdates == null || pendingUpdates.isEmpty()) {
            return List.of();
        }
        List<ReplayCommand> commands = new ArrayList<>(pendingUpdates.size());
        for (io.fuseflow.api.v1.PendingUpdate update : pendingUpdates) {
            Object input = null;
            if (update.getInput() != null && !update.getInput().isEmpty()) {
                input = JsonSupport.readJson(update.getInput().toStringUtf8());
            }
            commands.add(live.processUpdate(update.getUpdateId(), update.getName(), input));
        }
        return commands;
    }

    private void handleQueryTask(PollWorkflowTaskQueueResponse response) {
        QueryTask query = response.getQuery();
        String queryId = query.getQueryId();
        boolean failed = false;
        Object result = null;
        Map<String, Object> failure = null;
        LiveWorkflow temporary = null;
        try {
            UUID runId = UUID.fromString(response.getWorkflowExecution().getRunId());
            Class<?> workflowClass = workflows.get(response.getWorkflowType());
            if (workflowClass == null) {
                failed = true;
                failure =
                        Map.of(
                                "errorType", "UnknownWorkflowType",
                                "message", "Unknown workflow type: " + response.getWorkflowType());
            } else {
                LiveWorkflow live = null;
                if (query.getStrong()) {
                    live =
                            new LiveWorkflow(
                                    runId,
                                    response.getWorkflowExecution().getWorkflowId(),
                                    response.getWorkflowType(),
                                    workflowClass,
                                    replayEvents(response.getHistoryList()));
                    temporary = live;
                    // Replay to rebuild the instance; query commands are never sent to history.
                    live.startTask();
                } else {
                    LiveWorkflow cached = cache.get(runId);
                    if (cached != null && cached.workflowType().equals(response.getWorkflowType())) {
                        live = cached;
                    } else {
                        List<ReplayEvent> events = replayEvents(response.getHistoryList());
                        if (!events.isEmpty()) {
                            live =
                                    new LiveWorkflow(
                                            runId,
                                            response.getWorkflowExecution().getWorkflowId(),
                                            response.getWorkflowType(),
                                            workflowClass,
                                            events);
                            temporary = live;
                            live.startTask();
                        }
                    }
                }
                if (live != null) {
                    Object args = null;
                    if (query.getQueryArgs() != null && !query.getQueryArgs().isEmpty()) {
                        args = JsonSupport.readJson(query.getQueryArgs().toStringUtf8());
                    }
                    result = live.handleQuery(query.getQueryType(), args);
                } else {
                    failed = true;
                    failure =
                            Map.of(
                                    "errorType", "StickyStateMissing",
                                    "message", "No cached workflow state for eventual query");
                }
            }
        } catch (Throwable e) {
            failed = true;
            failure = failureData(e);
        } finally {
            if (temporary != null) {
                temporary.close();
            }
        }
        try {
            RespondQueryTaskCompletedRequest.Builder request =
                    RespondQueryTaskCompletedRequest.newBuilder().setQueryId(queryId);
            if (failed) {
                request.setFailure(jsonBytes(failure));
            } else {
                request.setResult(jsonBytes(result));
            }
            stub.respondQueryTaskCompleted(request.build());
        } catch (RuntimeException e) {
            if (running) {
                log.log(Level.WARNING, "Failed to respond to query: queryId=" + queryId, e);
            }
        }
    }

    private static List<ReplayEvent> replayEvents(List<HistoryEvent> history) {
        List<ReplayEvent> events = new ArrayList<>(history.size());
        for (HistoryEvent event : history) {
            events.add(toReplayEvent(event));
        }
        return events;
    }

    private void handleActivityTask(PollActivityTaskQueueResponse response) {
        String taskToken = response.getTaskToken();
        if (response.getCancelRequested()) {
            try {
                RespondActivityTaskCanceledRequest canceledRequest =
                        RespondActivityTaskCanceledRequest.newBuilder()
                                .setTaskToken(taskToken)
                                .setIdentity(identity)
                                .setDetails(jsonBytes(Map.of("message", "cancel requested")))
                                .build();
                retryTransient(() -> stub.respondActivityTaskCanceled(canceledRequest));
            } catch (RuntimeException e) {
                if (!isStaleToken(e) && running) {
                    log.log(Level.WARNING, "Failed to report canceled activity", e);
                }
            }
            return;
        }
        ActivityRegistration registration = activities.get(response.getActivityType());
        if (registration == null) {
            respondActivityFailed(
                    taskToken,
                    Map.of(
                            "errorType",
                            "UnknownActivityType",
                            "nonRetryable",
                            true,
                            "message",
                            "Unknown activity type: " + response.getActivityType()));
            return;
        }
        Object input = readJsonValue(response.getInput());
        Object heartbeatDetails = readJsonValue(response.getHeartbeatDetails());
        ActivityContext context =
                new ActivityContext(
                        this,
                        taskToken,
                        response.getWorkflowExecution().getWorkflowId(),
                        response.getWorkflowExecution().getRunId(),
                        response.getActivityId(),
                        response.getActivityType(),
                        response.getAttempt(),
                        heartbeatDetails,
                        response.getCancelRequested(),
                        response.getIdempotencyKey());
        ActivityContext previous = ActivityContext.install(context);
        try {
            Method method = registration.chooseMethod(input);
            Object[] arguments = convertArguments(method, input);
            method.setAccessible(true);
            Object result = method.invoke(registration.instance, arguments);
            RespondActivityTaskCompletedRequest.Builder request =
                    RespondActivityTaskCompletedRequest.newBuilder().setTaskToken(taskToken);
            if (result != null) {
                request.setResult(jsonBytes(result));
            }
            RespondActivityTaskCompletedRequest completedRequest = request.build();
            retryTransient(() -> stub.respondActivityTaskCompleted(completedRequest));
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            respondActivityFailed(taskToken, failureData(cause));
        } catch (RuntimeException e) {
            if (!isStaleToken(e)) {
                log.log(
                        Level.WARNING,
                        "Activity task failed on worker: activity=" + response.getActivityType(),
                        e);
            }
            if (!isStaleToken(e)) {
                respondActivityFailed(taskToken, failureData(e));
            }
        } catch (Throwable e) {
            respondActivityFailed(taskToken, failureData(e));
        } finally {
            ActivityContext.restore(previous);
        }
    }

    private void respondActivityFailed(String taskToken, Object failure) {
        try {
            RespondActivityTaskFailedRequest failedRequest =
                    RespondActivityTaskFailedRequest.newBuilder()
                            .setTaskToken(taskToken)
                            .setFailure(jsonBytes(failure))
                            .setIdentity(identity)
                            .build();
            retryTransient(() -> stub.respondActivityTaskFailed(failedRequest));
        } catch (RuntimeException e) {
            if (!isStaleToken(e) && running) {
                log.log(Level.WARNING, "Failed to report activity failure", e);
            }
        }
    }

    private static Object[] convertArguments(Method method, Object input) {
        int count = method.getParameterCount();
        if (count == 0) {
            return new Object[0];
        }
        if (count > 1) {
            throw new IllegalArgumentException(
                    "Activity method must take zero or one parameter: " + method.getName());
        }
        Object converted = input;
        Class<?> parameterType = method.getParameterTypes()[0];
        if (parameterType != Object.class && input != null) {
            converted = JsonSupport.convert(input, parameterType);
        }
        return new Object[] {converted};
    }

    private static ActivityRegistration registerActivity(Class<?> implementation) {
        return registerActivity(instantiate(implementation), implementation);
    }

    private static ActivityRegistration registerActivity(Object instance) {
        if (instance == null) {
            throw new IllegalArgumentException("activity instance is required");
        }
        return registerActivity(instance, instance.getClass());
    }

    private static ActivityRegistration registerActivity(Object instance, Class<?> implementation) {
        Map<String, Method> methods = new LinkedHashMap<>();
        for (Method method : implementation.getMethods()) {
            if (hasActivityMethod(implementation, method)) {
                methods.put(method.getName(), method);
            }
        }
        Method defaultMethod = methods.size() == 1 ? methods.values().iterator().next() : null;
        return new ActivityRegistration(
                activityTypeName(implementation), implementation, instance, methods, defaultMethod);
    }

    private static boolean hasActivityMethod(Class<?> implementation, Method method) {
        if (method.isAnnotationPresent(ActivityMethod.class)) {
            return true;
        }
        for (Class<?> type : allInterfaces(implementation)) {
            try {
                Method interfaceMethod =
                        type.getMethod(method.getName(), method.getParameterTypes());
                if (interfaceMethod.isAnnotationPresent(ActivityMethod.class)) {
                    return true;
                }
            } catch (NoSuchMethodException ignored) {
                // Method is not declared on this interface.
            }
        }
        return false;
    }

    private static String workflowTypeName(Class<?> implementation) {
        for (Class<?> type : allInterfaces(implementation)) {
            if (type.isAnnotationPresent(WorkflowInterface.class)) {
                return type.getSimpleName();
            }
        }
        if (implementation.isAnnotationPresent(WorkflowInterface.class)) {
            return implementation.getSimpleName();
        }
        return implementation.getSimpleName();
    }

    private static String activityTypeName(Class<?> implementation) {
        for (Class<?> type : allInterfaces(implementation)) {
            if (type.isAnnotationPresent(ActivityInterface.class)) {
                return type.getSimpleName();
            }
        }
        if (implementation.isAnnotationPresent(ActivityInterface.class)) {
            return implementation.getSimpleName();
        }
        return implementation.getSimpleName();
    }

    private static List<Class<?>> allInterfaces(Class<?> type) {
        List<Class<?>> result = new ArrayList<>();
        collectInterfaces(type, result);
        return result;
    }

    private static void collectInterfaces(Class<?> type, List<Class<?>> result) {
        if (type == null) {
            return;
        }
        for (Class<?> iface : type.getInterfaces()) {
            if (!result.contains(iface)) {
                result.add(iface);
                collectInterfaces(iface, result);
            }
        }
        collectInterfaces(type.getSuperclass(), result);
    }

    private static Object instantiate(Class<?> implementation) {
        try {
            Constructor<?> constructor = implementation.getDeclaredConstructor();
            constructor.setAccessible(true);
            return constructor.newInstance();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                    "Cannot create implementation " + implementation.getName(), e);
        }
    }

    private static ReplayEvent toReplayEvent(HistoryEvent event) {
        com.google.protobuf.Timestamp timestamp = event.getEventTime();
        Instant eventTime =
                timestamp.getSeconds() == 0 && timestamp.getNanos() == 0
                        ? null
                        : Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
        return new ReplayEvent(
                event.getEventId(),
                event.getEventType(),
                JsonSupport.readMap(event.getData().toStringUtf8()),
                eventTime);
    }

    private static Object readJsonValue(ByteString bytes) {
        if (bytes == null || bytes.isEmpty()) {
            return null;
        }
        return JsonSupport.readJson(bytes.toStringUtf8());
    }

    private static ByteString jsonBytes(Object value) {
        if (value == null) {
            return ByteString.EMPTY;
        }
        return ByteString.copyFromUtf8(JsonSupport.writeJson(value));
    }

    private static Map<String, Object> failureData(Throwable failure) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (failure instanceof ActivityFailureException activityFailure
                && activityFailure.failure() instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                result.put(String.valueOf(entry.getKey()), entry.getValue());
            }
            return result;
        }
        result.put("type", failure.getClass().getName());
        result.put("errorType", failure.getClass().getSimpleName());
        result.put("message", failure.getMessage());
        return result;
    }

    private void retryTransient(Runnable call) {
        for (int attempt = 0; ; attempt++) {
            try {
                call.run();
                return;
            } catch (StatusRuntimeException e) {
                if (!running
                        || attempt >= 4
                        || e.getStatus().getCode() != io.grpc.Status.Code.UNAVAILABLE) {
                    throw e;
                }
                sleepQuietly(20L * (attempt + 1));
            }
        }
    }

    private static boolean isStaleToken(RuntimeException error) {
        if (error instanceof StatusRuntimeException status) {
            return status.getStatus().getCode() == io.grpc.Status.Code.FAILED_PRECONDITION
                    || status.getStatus().getCode() == io.grpc.Status.Code.NOT_FOUND;
        }
        return false;
    }

    private static ManagedChannel buildChannel(String endpoint) {
        String target = endpoint.trim();
        boolean secure = false;
        if (target.startsWith("https://")) {
            secure = true;
            target = target.substring("https://".length());
        } else if (target.startsWith("http://")) {
            target = target.substring("http://".length());
        }
        NettyChannelBuilder builder = NettyChannelBuilder.forTarget(target);
        if (secure) {
            builder.useTransportSecurity();
        } else {
            builder.usePlaintext();
        }
        return builder.build();
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static ThreadFactory daemonFactory(String prefix) {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    private static final class ActivityRegistration {
        private final String typeName;
        private final Class<?> implementation;
        private final Object instance;
        private final Map<String, Method> methods;
        private final Method defaultMethod;

        private ActivityRegistration(
                String typeName,
                Class<?> implementation,
                Object instance,
                Map<String, Method> methods,
                Method defaultMethod) {
            this.typeName = typeName;
            this.implementation = implementation;
            this.instance = instance;
            this.methods = methods;
            this.defaultMethod = defaultMethod;
        }

        private Method chooseMethod(Object input) {
            if (defaultMethod != null) {
                return defaultMethod;
            }
            if (input instanceof Map<?, ?> map && map.get("method") instanceof String name) {
                Method method = methods.get(name);
                if (method != null) {
                    return method;
                }
            }
            throw new IllegalArgumentException(
                    "Cannot choose activity method for " + typeName);
        }
    }

    public static final class Builder {
        private String endpoint;
        private ManagedChannel channel;
        private String namespace;
        private String apiKey;
        private String taskQueue;
        private String identity = "worker-" + UUID.randomUUID();
        private String buildId;
        private boolean stickyEnabled = true;
        private long stickyScheduleToStartTimeoutMs = 5_000;
        private int maxWorkflowTaskConcurrency = 8;
        private int maxActivityConcurrency = 32;
        private int activityPollers = 4;
        private int maxCachedWorkflows = 512;
        private Duration shutdownTimeout = Duration.ofSeconds(30);
        private final List<Class<?>> workflowClasses = new ArrayList<>();
        private final List<Class<?>> activityClasses = new ArrayList<>();
        private final List<Object> activityInstances = new ArrayList<>();

        private Builder() {
        }

        public Builder endpoint(String value) {
            this.endpoint = value;
            return this;
        }

        public Builder channel(ManagedChannel value) {
            this.channel = value;
            return this;
        }

        public Builder namespace(String value) {
            this.namespace = value;
            return this;
        }

        public Builder apiKey(String value) {
            this.apiKey = value;
            return this;
        }

        public Builder taskQueue(String value) {
            this.taskQueue = value;
            return this;
        }

        public Builder identity(String value) {
            this.identity = value;
            return this;
        }

        public Builder buildId(String value) {
            this.buildId = value;
            return this;
        }

        public Builder stickyEnabled(boolean value) {
            this.stickyEnabled = value;
            return this;
        }

        public Builder stickyScheduleToStartTimeout(Duration value) {
            if (value != null && !value.isNegative() && !value.isZero()) {
                this.stickyScheduleToStartTimeoutMs = value.toMillis();
            }
            return this;
        }

        public Builder maxWorkflowTaskConcurrency(int value) {
            this.maxWorkflowTaskConcurrency = value;
            return this;
        }

        public Builder maxActivityConcurrency(int value) {
            this.maxActivityConcurrency = value;
            return this;
        }

        public Builder activityPollers(int value) {
            this.activityPollers = value;
            return this;
        }

        public Builder maxCachedWorkflows(int value) {
            this.maxCachedWorkflows = value;
            return this;
        }

        public Builder shutdownTimeout(Duration value) {
            if (value != null) {
                this.shutdownTimeout = value;
            }
            return this;
        }

        public Builder addWorkflow(Class<?> workflowImplementation) {
            this.workflowClasses.add(workflowImplementation);
            return this;
        }

        public Builder addActivity(Class<?> activityImplementation) {
            this.activityClasses.add(activityImplementation);
            return this;
        }

        public Builder addActivity(Object activityInstance) {
            if (activityInstance == null) {
                throw new IllegalArgumentException("activity instance is required");
            }
            this.activityInstances.add(activityInstance);
            return this;
        }

        public Worker build() {
            return new Worker(this);
        }
    }
}
