package io.fuseflow.history.engine;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.matching.MatchingStub;
import io.fuseflow.history.model.PollActivityTaskRequest;
import io.fuseflow.history.model.QueryWorkflowResult;
import io.fuseflow.history.model.SignalWorkflowRequest;
import io.fuseflow.history.model.UpdateWorkflowRequest;
import io.fuseflow.history.model.UpdateWorkflowResult;
import io.fuseflow.history.model.PollWorkflowTaskRequest;
import io.fuseflow.history.model.PolledActivityTask;
import io.fuseflow.history.model.PolledWorkflowTask;
import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StickyAttributes;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.history.model.WorkflowCommand;
import io.fuseflow.history.model.WorkflowDescription;
import io.fuseflow.history.model.WorkflowHistory;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Entry point for the history core. It wires the focused handlers and delegates each operation to
 * them.
 */
public final class HistoryEngine {

    public static final Duration DEFAULT_SHARD_LEASE_TTL = Duration.ofSeconds(20);

    private final HistorySupport support;
    private final WorkflowStarter workflowStarter;
    private final WorkflowQueryHandler workflowQueries;
    private final TerminateWorkflowHandler workflowTerminator;
    private final WorkflowTaskHandler workflowTasks;
    private final ActivityTaskHandler activityTasks;
    private final ShardTaskProcessor shardTasks;
    private final SignalWorkflowHandler signals;
    private final UpdateWorkflowHandler updates;
    private final RetentionHandler retentionHandler;
    private final Clock clock;

    public HistoryEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            String nodeId,
            Duration shardLeaseTtl,
            Clock clock) {
        this(
                executionStore,
                metadataStore,
                visibilityStore,
                matching,
                shardMap,
                nodeId,
                shardLeaseTtl,
                clock,
                new NoopArchivalStore(),
                null,
                RetentionHandler.DEFAULT_ALERT_WINDOW);
    }

    public HistoryEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            String nodeId,
            Duration shardLeaseTtl,
            Clock clock,
            ArchivalStore archivalStore,
            Duration retentionOverride,
            Duration archiveAlertWindow) {
        Duration leaseTtl = shardLeaseTtl == null ? DEFAULT_SHARD_LEASE_TTL : shardLeaseTtl;
        Clock effectiveClock = clock == null ? Clock.systemUTC() : clock;
        this.clock = effectiveClock;
        ShardOwnership shards = new ShardOwnership(executionStore, nodeId, leaseTtl);
        this.support =
                new HistorySupport(
                        executionStore,
                        metadataStore,
                        visibilityStore,
                        matching,
                        shardMap,
                        shards,
                        effectiveClock,
                        retentionOverride);
        this.workflowStarter = new WorkflowStarter(metadataStore, support);
        this.workflowQueries = new WorkflowQueryHandler(support, archivalStore);
        this.workflowTerminator = new TerminateWorkflowHandler(support);
        UpdateCoordinator updateCoordinator = new UpdateCoordinator();
        this.workflowTasks =
                new WorkflowTaskHandler(support, updateCoordinator, workflowQueries);
        this.activityTasks = new ActivityTaskHandler(support);
        this.retentionHandler =
                new RetentionHandler(support, archivalStore, effectiveClock, archiveAlertWindow);
        this.shardTasks = new ShardTaskProcessor(support, retentionHandler);
        this.signals = new SignalWorkflowHandler(support);
        this.updates = new UpdateWorkflowHandler(support, updateCoordinator);
    }

    public HistoryEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            String nodeId) {
        this(
                executionStore,
                metadataStore,
                visibilityStore,
                matching,
                shardMap,
                nodeId,
                DEFAULT_SHARD_LEASE_TTL,
                Clock.systemUTC());
    }

    public StartWorkflowResult startWorkflow(StartWorkflowRequest request) {
        return workflowStarter.start(request);
    }

    public WorkflowDescription describeWorkflow(UUID namespaceId, String workflowId, UUID runId) {
        return workflowQueries.describe(namespaceId, workflowId, runId);
    }

    public WorkflowHistory getHistory(
            UUID namespaceId, String workflowId, UUID runId, long fromEventId, int maxBytes) {
        return workflowQueries.history(namespaceId, workflowId, runId, fromEventId, maxBytes);
    }

    public WorkflowHistory getWorkflowTaskHistory(String taskToken, String nextPageToken) {
        return workflowTasks.historyForTask(taskToken, nextPageToken);
    }

    public void signalWorkflow(SignalWorkflowRequest request) {
        signals.signal(request);
    }

    public StartWorkflowResult signalWithStart(
            StartWorkflowRequest start, String signalName, Object signalInput) {
        if (start == null) {
            throw new HistoryException(
                    HistoryException.Code.INVALID_ARGUMENT, "Start request is required");
        }
        HistorySupport.requireText(signalName, "signalName");
        int shardId = support.shardIdFor(start.namespaceId(), start.workflowId());
        CurrentExecution current =
                support.executionStore()
                        .getCurrentExecution(shardId, start.namespaceId(), start.workflowId());
        if (current != null && current.status() == WorkflowStatus.RUNNING) {
            signals.signal(
                    new SignalWorkflowRequest(
                            start.namespaceId(),
                            start.workflowId(),
                            current.runId(),
                            signalName,
                            signalInput,
                            start.requestId(),
                            start.identity()));
            return new StartWorkflowResult(
                    start.namespaceId(), start.workflowId(), current.runId(), false);
        }
        try {
            StartWorkflowResult result = workflowStarter.start(start);
            signals.signal(
                    new SignalWorkflowRequest(
                            start.namespaceId(),
                            start.workflowId(),
                            result.runId(),
                            signalName,
                            signalInput,
                            start.requestId(),
                            start.identity()));
            return result;
        } catch (HistoryException e) {
            if (e.code() == HistoryException.Code.ALREADY_EXISTS) {
                CurrentExecution existing =
                        support.executionStore()
                                .getCurrentExecution(
                                        shardId, start.namespaceId(), start.workflowId());
                if (existing != null && existing.status() == WorkflowStatus.RUNNING) {
                    signals.signal(
                            new SignalWorkflowRequest(
                                    start.namespaceId(),
                                    start.workflowId(),
                                    existing.runId(),
                                    signalName,
                                    signalInput,
                                    start.requestId(),
                                    start.identity()));
                    return new StartWorkflowResult(
                            start.namespaceId(),
                            start.workflowId(),
                            existing.runId(),
                            false);
                }
            }
            throw e;
        }
    }

    public void requestCancelWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String cause,
            String identity) {
        signals.requestCancel(namespaceId, workflowId, runId, cause, identity);
    }

    public QueryWorkflowResult queryWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String queryType,
            Object queryArgs,
            String consistency,
            String queryRejectCondition,
            Duration timeout) {
        return workflowQueries.query(
                namespaceId,
                workflowId,
                runId,
                queryType,
                queryArgs,
                consistency,
                queryRejectCondition,
                timeout);
    }

    public void respondQueryTaskCompleted(String queryId, Object result, Object failure) {
        workflowQueries.respondQueryCompleted(queryId, result, failure);
    }

    public UpdateWorkflowResult updateWorkflow(UpdateWorkflowRequest request) {
        return updates.update(request);
    }

    public void terminateWorkflow(
            UUID namespaceId, String workflowId, UUID runId, String reason, Object details, String identity) {
        workflowTerminator.terminate(namespaceId, workflowId, runId, reason, details, identity);
    }

    public Optional<PolledWorkflowTask> pollWorkflowTask(
            UUID namespaceId, String taskQueue, String identity, Duration timeout) {
        return workflowTasks.poll(namespaceId, taskQueue, identity, timeout);
    }

    public Optional<PolledWorkflowTask> pollWorkflowTask(PollWorkflowTaskRequest request) {
        return workflowTasks.poll(request);
    }

    public void respondWorkflowTaskCompleted(
            String taskToken, List<WorkflowCommand> commands, String identity) {
        workflowTasks.respondCompleted(taskToken, commands, identity);
    }

    public void respondWorkflowTaskCompleted(
            String taskToken,
            List<WorkflowCommand> commands,
            String identity,
            StickyAttributes stickyAttributes) {
        workflowTasks.respondCompleted(taskToken, commands, identity, stickyAttributes);
    }

    public void respondWorkflowTaskFailed(
            String taskToken, String cause, Object failure, String identity) {
        workflowTasks.respondFailed(taskToken, cause, failure, identity);
    }

    public Optional<PolledActivityTask> pollActivityTask(
            UUID namespaceId, String taskQueue, String identity, Duration timeout) {
        return activityTasks.poll(namespaceId, taskQueue, identity, timeout);
    }

    public Optional<PolledActivityTask> pollActivityTask(PollActivityTaskRequest request) {
        return activityTasks.poll(request);
    }

    public void respondActivityTaskCompleted(String taskToken, Object result) {
        activityTasks.respondCompleted(taskToken, result);
    }

    public void respondActivityTaskFailed(String taskToken, Object failure, String identity) {
        activityTasks.respondFailed(taskToken, failure, identity);
    }

    public void respondActivityTaskCanceled(String taskToken, Object details, String identity) {
        activityTasks.respondCanceled(taskToken, details, identity);
    }

    public boolean recordActivityTaskHeartbeat(String taskToken, Object details) {
        return activityTasks.recordHeartbeat(taskToken, details);
    }

    public void respondActivityTaskCompletedById(
            UUID namespaceId, String workflowId, UUID runId, String activityId, Object result) {
        activityTasks.respondCompletedById(namespaceId, workflowId, runId, activityId, result);
    }

    public void respondActivityTaskFailedById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object failure,
            String identity) {
        activityTasks.respondFailedById(
                namespaceId, workflowId, runId, activityId, failure, identity);
    }

    public void respondActivityTaskCanceledById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object details,
            String identity) {
        activityTasks.respondCanceledById(
                namespaceId, workflowId, runId, activityId, details, identity);
    }

    public void processShardTasksOnce() {
        shardTasks.processAll();
    }

    public int processShard(int shardId) {
        return shardTasks.process(shardId);
    }

    public void renewOwnedShards() {
        support.shards().renewOwned();
    }

    public Map<Integer, Long> ownedShards() {
        return support.shards().ownedShards();
    }

    public List<RetentionAlert> activeAlerts() {
        return retentionHandler.activeAlerts();
    }

    /**
     * Archives (when enabled) and deletes one run. Used by namespace force delete.
     */
    public boolean purgeRun(
            UUID namespaceId, String workflowId, UUID runId, boolean allowOpen) {
        return retentionHandler.purge(namespaceId, workflowId, runId, allowOpen);
    }

    /**
     * Heartbeats this history node in the service membership table.
     */
    public void heartbeatNode() {
        try {
            support.metadataStore()
                    .upsertNode(
                            new ServiceNode(
                                    nodeId(),
                                    ServiceNode.NodeRole.HISTORY,
                                    nodeId(),
                                    clock.instant(),
                                    null));
        } catch (RuntimeException e) {
            org.slf4j.LoggerFactory.getLogger(HistoryEngine.class)
                    .warn("History node heartbeat failed", e);
        }
    }

    public String nodeId() {
        return support.shards().nodeId();
    }

    public TaskQueueDescription describeTaskQueue(UUID namespaceId, String queueName) {
        return support.matching().describe(namespaceId, queueName);
    }

    public List<TaskQueueMetadata> listTaskQueues(UUID namespaceId) {
        return support.metadataStore().listTaskQueues(namespaceId);
    }
}
