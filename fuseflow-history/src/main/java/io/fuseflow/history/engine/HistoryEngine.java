package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.matching.MatchingStub;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.QueryWorkflowResult;
import io.fuseflow.contracts.model.SignalWorkflowRequest;
import io.fuseflow.contracts.model.UpdateWorkflowRequest;
import io.fuseflow.contracts.model.UpdateWorkflowResult;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.model.WorkflowDescription;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.VisibilityPage;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityRecord;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;
import io.fuseflow.contracts.model.WorkflowStatus;
import io.fuseflow.history.visibility.VisibilityQueryParser;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.UUID;

/**
 * Entry point for the history core. It wires the focused handlers and delegates each operation to
 * them.
 */
public final class HistoryEngine {

    public static final Duration DEFAULT_SHARD_LEASE_TTL = Duration.ofSeconds(20);
    public static final Duration DEFAULT_LONG_POLL_TIMEOUT = Duration.ofSeconds(20);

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
    private final Duration longPollTimeout;
    private final Clock clock;
    private final String nodeAddress;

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
        this(
                executionStore,
                metadataStore,
                visibilityStore,
                matching,
                shardMap,
                nodeId,
                nodeId,
                shardLeaseTtl,
                clock,
                archivalStore,
                retentionOverride,
                archiveAlertWindow);
    }

    public HistoryEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            String nodeId,
            String nodeAddress,
            Duration shardLeaseTtl,
            Clock clock,
            ArchivalStore archivalStore,
            Duration retentionOverride,
            Duration archiveAlertWindow) {
        this(
                executionStore,
                metadataStore,
                visibilityStore,
                matching,
                shardMap,
                nodeId,
                nodeAddress,
                shardLeaseTtl,
                clock,
                archivalStore,
                retentionOverride,
                archiveAlertWindow,
                DEFAULT_LONG_POLL_TIMEOUT);
    }

    public HistoryEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            String nodeId,
            String nodeAddress,
            Duration shardLeaseTtl,
            Clock clock,
            ArchivalStore archivalStore,
            Duration retentionOverride,
            Duration archiveAlertWindow,
            Duration longPollTimeout) {
        this(
                executionStore,
                metadataStore,
                visibilityStore,
                matching,
                shardMap,
                nodeId,
                nodeAddress,
                shardLeaseTtl,
                clock,
                archivalStore,
                retentionOverride,
                archiveAlertWindow,
                longPollTimeout,
                0);
    }

    public HistoryEngine(
            ExecutionStore executionStore,
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            MatchingStub matching,
            ShardMap shardMap,
            String nodeId,
            String nodeAddress,
            Duration shardLeaseTtl,
            Clock clock,
            ArchivalStore archivalStore,
            Duration retentionOverride,
            Duration archiveAlertWindow,
            Duration longPollTimeout,
            int maxShardsPerNode) {
        Duration leaseTtl = shardLeaseTtl == null ? DEFAULT_SHARD_LEASE_TTL : shardLeaseTtl;
        Clock effectiveClock = clock == null ? Clock.systemUTC() : clock;
        this.clock = effectiveClock;
        this.longPollTimeout =
                longPollTimeout == null || longPollTimeout.isNegative()
                        ? DEFAULT_LONG_POLL_TIMEOUT
                        : longPollTimeout;
        this.nodeAddress =
                nodeAddress == null || nodeAddress.isBlank() ? nodeId : nodeAddress;
        ShardOwnership shards =
                new ShardOwnership(executionStore, nodeId, leaseTtl, maxShardsPerNode);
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
        this.workflowQueries =
                new WorkflowQueryHandler(support, archivalStore, this.longPollTimeout);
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

    public WorkflowHistory getHistory(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            int maxBytes,
            boolean waitForNewEvent) {
        return workflowQueries.history(
                namespaceId, workflowId, runId, fromEventId, maxBytes, waitForNewEvent);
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

    public int shardIdFor(UUID namespaceId, String workflowId) {
        return support.shardIdFor(namespaceId, workflowId);
    }

    public int shardForTaskToken(String taskToken) {
        TaskToken token = TaskToken.decode(taskToken);
        return support.shardIdFor(token.namespaceId(), token.workflowId());
    }

    /**
     * Returns the live peer address of the active shard owner when another node owns the shard.
     */
    public Optional<String> remoteShardOwnerAddress(int shardId) {
        String ownerId = support.remoteOwnerId(shardId);
        if (ownerId == null) {
            return Optional.empty();
        }
        for (ServiceNode node :
                support.metadataStore().listLiveNodes(clock.instant().minusSeconds(60))) {
            if (node.role() == ServiceNode.NodeRole.HISTORY && node.nodeId().equals(ownerId)) {
                return Optional.of(node.address());
            }
        }
        return Optional.empty();
    }

    public List<String> liveHistoryPeerAddresses() {
        List<String> result = new ArrayList<>();
        for (ServiceNode node :
                support.metadataStore().listLiveNodes(clock.instant().minusSeconds(60))) {
            if (node.role() == ServiceNode.NodeRole.HISTORY
                    && !node.nodeId().equals(nodeId())) {
                result.add(node.address());
            }
        }
        return result;
    }

    public Optional<PolledWorkflowTask> acceptPolledWorkflowTask(
            MatchingTask task, PollWorkflowTaskRequest request) {
        return workflowTasks.handlePolled(task, request);
    }

    public Optional<PolledActivityTask> acceptPolledActivityTask(
            MatchingTask task, PollActivityTaskRequest request) {
        return activityTasks.handlePolled(task, request);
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

    /**
     * Scans shard states for free or expired leases and claims a few within this node's capacity.
     */
    public int claimUnownedShardsOnce(int maxClaims) {
        List<ShardState> states = support.executionStore().listShardStates();
        return support.shards().claimExpired(states, clock.instant(), maxClaims);
    }

    /**
     * Releases all shards owned by this node during graceful shutdown.
     */
    public void releaseOwnedShards() {
        support.shards().releaseAll();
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

    /** Deletes a closed run on operator request. */
    public void deleteWorkflowExecution(UUID namespaceId, String workflowId, UUID runId) {
        retentionHandler.deleteClosedRun(namespaceId, workflowId, runId);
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
                                    nodeAddress,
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
    /**
     * Releases misplaced shards up to the per-pass cap. Internal worker calls this through the
     * history admin RPC; target nodes claim released shards lazily.
     */
    public Map<String, Object> rebalanceShards(Map<String, Object> input) {
        Map<String, Object> safe = input == null ? Map.of() : input;
        Instant now = clock.instant();
        long heartbeatTtlMs = longValue(safe.get("heartbeatTtlMs"), 20_000L);
        int maxShardReleases = (int) longValue(safe.get("maxShardReleases"), 16L);
        List<ServiceNode> liveNodes =
                support.metadataStore()
                        .listLiveNodes(now.minusMillis(Math.max(0, heartbeatTtlMs)));
        List<String> historyNodes = new ArrayList<>();
        for (ServiceNode node : liveNodes) {
            if (node.role() == ServiceNode.NodeRole.HISTORY) {
                historyNodes.add(node.nodeId());
            }
        }
        historyNodes.sort(Comparator.naturalOrder());
        int releasedShards = 0;
        if (!historyNodes.isEmpty()) {
            List<ShardState> shards = new ArrayList<>(support.executionStore().listShardStates());
            shards.sort(Comparator.comparingInt(ShardState::shardId));
            for (int i = 0; i < shards.size() && releasedShards < maxShardReleases; i++) {
                ShardState state = shards.get(i);
                if (state.ownerId() == null) {
                    continue;
                }
                String target = historyNodes.get(i % historyNodes.size());
                if (target.equals(state.ownerId())) {
                    continue;
                }
                try {
                    if (support.executionStore()
                            .releaseShard(state.shardId(), state.ownerId(), state.rangeId())) {
                        releasedShards++;
                    }
                } catch (RuntimeException e) {
                    org.slf4j.LoggerFactory.getLogger(HistoryEngine.class)
                            .warn("Failed to release shard {} during rebalance", state.shardId(), e);
                }
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("nowEpochMs", now.toEpochMilli());
        result.put("releasedShards", releasedShards);
        result.put("liveHistoryNodes", historyNodes.size());
        return result;
    }

    private static long longValue(Object value, long fallback) {
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** Number of open runs in a namespace. Used by namespace graceful delete. */
    public long countOpenExecutions(UUID namespaceId) {
        VisibilityQuery query =
                VisibilityQuery.builder().status(WorkflowStatus.RUNNING).build();
        long open = 0;
        String token = null;
        while (true) {
            VisibilityPage page =
                    support.visibilityStore()
                            .list(namespaceId, query, OrderBy.START_TIME_ASC, token, 200);
            for (VisibilityRecord run : page.items()) {
                CurrentExecution current =
                        support.executionStore()
                                .getCurrentExecution(
                                        support.shardIdFor(namespaceId, run.workflowId()),
                                        namespaceId,
                                        run.workflowId());
                if (current != null && current.status() == WorkflowStatus.RUNNING) {
                    open++;
                }
            }
            token = page.nextPageToken();
            if (token == null || token.isBlank()) {
                return open;
            }
        }
    }

    /**
     * Terminates open runs, purges all runs, and removes visibility rows before the API deletes
     * namespace metadata.
     */
    public void cleanupNamespace(UUID namespaceId, String namespaceName) {
        List<VisibilityRecord> runs = new ArrayList<>();
        String token = null;
        while (true) {
            VisibilityPage page =
                    support.visibilityStore()
                            .list(
                                    namespaceId,
                                    VisibilityQuery.all(),
                                    OrderBy.START_TIME_ASC,
                                    token,
                                    200);
            runs.addAll(page.items());
            token = page.nextPageToken();
            if (token == null || token.isBlank()) {
                break;
            }
        }
        for (VisibilityRecord run : runs) {
            if (run.status() == WorkflowStatus.RUNNING) {
                try {
                    workflowTerminator.terminate(
                            namespaceId,
                            run.workflowId(),
                            run.runId(),
                            "Namespace deleted: " + namespaceName,
                            null,
                            "fuseflow-api");
                } catch (HistoryException e) {
                    if (e.code() != Code.NOT_FOUND && e.code() != Code.FAILED_PRECONDITION) {
                        throw e;
                    }
                }
            }
        }
        for (VisibilityRecord run : runs) {
            retentionHandler.purge(namespaceId, run.workflowId(), run.runId(), true);
        }
        support.visibilityStore().deleteNamespace(namespaceId);
    }

    /** Lists visible executions using the raw query string from REST or gRPC. */
    public VisibilityPage listWorkflows(
            UUID namespaceId,
            String query,
            String orderBy,
            String nextPageToken,
            int pageSize) {
        if (pageSize < 1 || pageSize > 1_000) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "pageSize must be in range 1..1000");
        }
        VisibilityQuery parsed = VisibilityQueryParser.parse(query, searchAttributeTypes());
        return support.visibilityStore()
                .list(namespaceId, parsed, parseOrderBy(orderBy), nextPageToken, pageSize);
    }

    /** Counts visible executions using the raw query string from REST or gRPC. */
    public long countWorkflows(UUID namespaceId, String query) {
        VisibilityQuery parsed = VisibilityQueryParser.parse(query, searchAttributeTypes());
        return support.visibilityStore().count(namespaceId, parsed);
    }

    public boolean isSearchAttributeInUse(String name) {
        return support.visibilityStore().isSearchAttributeInUse(name);
    }

    private Map<String, SearchAttributeType> searchAttributeTypes() {
        Map<String, SearchAttributeType> types = new java.util.HashMap<>();
        for (SearchAttribute attribute : support.metadataStore().listSearchAttributes()) {
            types.put(attribute.name(), attribute.type());
        }
        return types;
    }

    private static OrderBy parseOrderBy(String value) {
        if (value == null || value.isBlank()) {
            return OrderBy.START_TIME_DESC;
        }
        try {
            return OrderBy.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Unknown orderBy: " + value);
        }
    }

}
