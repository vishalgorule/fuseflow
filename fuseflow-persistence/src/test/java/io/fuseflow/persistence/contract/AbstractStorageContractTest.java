package io.fuseflow.persistence.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.persistence.routing.ClusterBootstrap;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.ShardRing;
import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ShardGroup;
import io.fuseflow.persistence.spi.model.ShardPlacement;
import io.fuseflow.persistence.spi.model.AttributeValue;
import io.fuseflow.persistence.spi.model.BacklogStats;
import io.fuseflow.persistence.spi.model.CreateExecutionRequest;
import io.fuseflow.contracts.model.ConflictPolicy;
import io.fuseflow.contracts.model.ReusePolicy;
import io.fuseflow.persistence.spi.model.CreateExecutionResult;
import io.fuseflow.persistence.spi.model.CreateExecutionResult.CreateOutcome;
import io.fuseflow.persistence.spi.model.CurrentExecution;
import io.fuseflow.persistence.spi.model.ExecutionLoad;
import io.fuseflow.persistence.spi.model.ExecutionSnapshot;
import io.fuseflow.persistence.spi.model.ExecutionUpdateRequest;
import io.fuseflow.persistence.spi.model.ExecutionUpdateResult;
import io.fuseflow.persistence.spi.model.ExistingRunTermination;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.contracts.matching.MatchingTask;
import io.fuseflow.contracts.matching.MatchingTask.MatchingTaskKind;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Namespace.NamespaceStatus;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.PartitionLease;
import io.fuseflow.persistence.spi.model.RequestIdRecord;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ServiceNode.NodeRole;
import io.fuseflow.persistence.spi.model.ShardLease;
import io.fuseflow.persistence.spi.model.ShardState;
import io.fuseflow.persistence.spi.model.ShardTask;
import io.fuseflow.persistence.spi.model.ShardTask.ShardTaskKind;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;
import io.fuseflow.persistence.spi.model.VisibilityPage;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityQuery.AttributeOp;
import io.fuseflow.persistence.spi.model.VisibilityRecord;
import io.fuseflow.contracts.model.WorkflowStatus;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

/**
 * Shared store contract suite. Every backend adapter must pass this suite.
 */
public abstract class AbstractStorageContractTest {

    private static final AtomicInteger SHARD_SEQUENCE = new AtomicInteger(1);

    protected abstract MetadataStore metadataStore();

    protected abstract ExecutionStore executionStore();

    protected abstract TaskStore taskStore();

    protected abstract VisibilityStore visibilityStore();

    protected abstract TaskStore taskStoreWithBacklogCap(int cap);

    protected static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    /**
     * JSONB normalizes whitespace, so compare JSON without spaces.
     */
    protected static String json(String value) {
        return value == null ? null : value.replaceAll("\\s+", "");
    }

    protected static HistoryEvent event(long eventId, String type) {
        return new HistoryEvent(eventId, now(), type, "{\"event\":" + eventId + "}");
    }

    private int newShard() {
        return SHARD_SEQUENCE.getAndIncrement();
    }

    private ShardState claim(int shardId, String owner) {
        ShardState state = executionStore().claimShard(shardId, owner, Duration.ofSeconds(20));
        assertNotNull(state);
        return state;
    }

    private CreateExecutionRequest.Builder startRequest(
            int shardId, long rangeId, UUID namespaceId, String workflowId, UUID runId) {
        return CreateExecutionRequest.builder()
                .shardId(shardId)
                .rangeId(rangeId)
                .namespaceId(namespaceId)
                .workflowId(workflowId)
                .runId(runId)
                .workflowType("OrderWorkflow")
                .taskQueue("orders")
                .startTime(now())
                .events(List.of(event(1, "WorkflowExecutionStarted")));
    }

    // ---------------------------------------------------------------- Metadata

    @Test
    void namespaceCrudAndVersionConflict() {
        MetadataStore store = metadataStore();
        UUID id = UUID.randomUUID();
        String name = "ns-" + id;
        Namespace created =
                store.createNamespace(
                        Namespace.builder()
                                .namespaceId(id)
                                .name(name)
                                .description("test")
                                .ownerEmail("owner@example.com")
                                .retentionDays(7)
                                .apiRateLimitRps(100)
                                .taskQueueRateLimitOps(200)
                                .build());
        assertEquals(id, created.namespaceId());
        assertEquals(name, created.name());
        assertEquals(NamespaceStatus.REGISTERED, created.status());
        assertEquals(0L, created.version());

        Namespace byId = store.getNamespace(id);
        assertNotNull(byId);
        assertEquals(name, byId.name());
        assertEquals(name, store.getNamespaceByName(name).name());

        assertThrows(
                StoreException.AlreadyExists.class,
                () ->
                        store.createNamespace(
                                Namespace.builder().namespaceId(UUID.randomUUID()).name(name).build()));

        Namespace updated =
                store.updateNamespace(
                        Namespace.builder()
                                .namespaceId(id)
                                .name(name)
                                .status(NamespaceStatus.DEPRECATED)
                                .retentionDays(14)
                                .updatedAt(now())
                                .build(),
                        0L);
        assertEquals(NamespaceStatus.DEPRECATED, updated.status());
        assertEquals(14, updated.retentionDays());
        assertEquals(1L, updated.version());

        assertThrows(
                StoreException.Conflict.class,
                () ->
                        store.updateNamespace(
                                Namespace.builder().namespaceId(id).name(name).retentionDays(30).build(), 0L));
        assertThrows(
                StoreException.NotFound.class,
                () ->
                        store.updateNamespace(
                                Namespace.builder().namespaceId(UUID.randomUUID()).name("missing").build(), 0L));

        store.deleteNamespace(id);
        assertNull(store.getNamespace(id));
        assertThrows(StoreException.NotFound.class, () -> store.deleteNamespace(id));
    }

    @Test
    void namespaceListingReturnsAllSorted() {
        MetadataStore store = metadataStore();
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        store.createNamespace(Namespace.builder().namespaceId(first).name("b-" + suffix).build());
        store.createNamespace(Namespace.builder().namespaceId(second).name("a-" + suffix).build());
        List<Namespace> names = store.listNamespaces();
        List<String> matching =
                names.stream().map(Namespace::name).filter(n -> n.endsWith(suffix)).toList();
        assertEquals(List.of("a-" + suffix, "b-" + suffix), matching);
    }

    @Test
    void searchAttributeRegistry() {
        MetadataStore store = metadataStore();
        String name = "attr_" + UUID.randomUUID().toString().replace("-", "");
        SearchAttribute attribute = new SearchAttribute(name, SearchAttributeType.DATETIME, now());
        store.registerSearchAttribute(attribute);
        assertThrows(
                StoreException.AlreadyExists.class, () -> store.registerSearchAttribute(attribute));
        assertTrue(
                store.listSearchAttributes().stream()
                        .anyMatch(a -> a.name().equals(name) && a.type() == SearchAttributeType.DATETIME));
        store.removeSearchAttribute(name);
        assertFalse(store.listSearchAttributes().stream().anyMatch(a -> a.name().equals(name)));
    }

    @Test
    void serviceNodeMembership() {
        MetadataStore store = metadataStore();
        String nodeId = "node-" + UUID.randomUUID();
        Instant old = now().minusSeconds(60);
        store.upsertNode(new ServiceNode(nodeId, NodeRole.HISTORY, "10.0.0.1:9000", now(), "{}"));
        store.upsertNode(new ServiceNode(nodeId + "-old", NodeRole.API, "10.0.0.2:9000", old, null));
        List<ServiceNode> live = store.listLiveNodes(old.plusSeconds(1));
        assertTrue(live.stream().anyMatch(n -> n.nodeId().equals(nodeId)));
        assertFalse(live.stream().anyMatch(n -> n.nodeId().equals(nodeId + "-old")));
        store.upsertNode(new ServiceNode(nodeId, NodeRole.MATCHING, "10.0.0.3:9000", now(), null));
        assertTrue(
                store.listLiveNodes(old.plusSeconds(1)).stream()
                        .anyMatch(
                                n ->
                                        n.nodeId().equals(nodeId)
                                                && n.role() == NodeRole.MATCHING
                                                && n.address().equals("10.0.0.3:9000")));
        store.deleteNode(nodeId);
        assertFalse(
                store.listLiveNodes(old.plusSeconds(1)).stream().anyMatch(n -> n.nodeId().equals(nodeId)));
    }

    @Test
    void lazyTaskQueueCreationAndUpdate() {
        MetadataStore store = metadataStore();
        UUID namespaceId = UUID.randomUUID();
        String queue = "q-" + UUID.randomUUID();
        Instant t0 = now();
        TaskQueueMetadata created = store.getOrCreateTaskQueue(namespaceId, queue, t0);
        assertEquals(4, created.partitionCount());
        assertEquals(queue, created.name());
        TaskQueueMetadata again = store.getOrCreateTaskQueue(namespaceId, queue, t0.plusSeconds(5));
        assertEquals(created.createdAt(), again.createdAt());

        TaskQueueMetadata updated =
                store.upsertTaskQueue(
                        TaskQueueMetadata.builder()
                                .namespaceId(namespaceId)
                                .name(queue)
                                .partitionCount(16)
                                .rateLimitOpsPerSec(50)
                                .versioningJson("{\"mode\":\"PINNED\"}")
                                .createdAt(t0)
                                .lastUsedAt(t0.plusSeconds(10))
                                .build());
        assertEquals(4, updated.partitionCount());
        assertEquals(50, updated.rateLimitOpsPerSec());
        assertEquals(json("{\"mode\":\"PINNED\"}"), json(updated.versioningJson()));
        assertNotNull(store.getTaskQueue(namespaceId, queue));
        assertNull(store.getTaskQueue(namespaceId, "missing"));
        assertTrue(store.listTaskQueues(namespaceId).stream().anyMatch(q -> q.name().equals(queue)));

        String customQueue = "q-custom-" + UUID.randomUUID();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        TaskQueueMetadata.builder()
                                .namespaceId(namespaceId)
                                .name("bad")
                                .partitionCount(0)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        TaskQueueMetadata.builder()
                                .namespaceId(namespaceId)
                                .name("bad")
                                .partitionCount(65)
                                .build());
        TaskQueueMetadata createdWithCount =
                store.upsertTaskQueue(
                        TaskQueueMetadata.builder()
                                .namespaceId(namespaceId)
                                .name(customQueue)
                                .partitionCount(8)
                                .createdAt(t0)
                                .lastUsedAt(t0)
                                .build());
        assertEquals(8, createdWithCount.partitionCount());
        TaskQueueMetadata unchanged =
                store.upsertTaskQueue(
                        TaskQueueMetadata.builder()
                                .namespaceId(namespaceId)
                                .name(customQueue)
                                .partitionCount(64)
                                .createdAt(t0)
                                .lastUsedAt(t0.plusSeconds(1))
                                .build());
        assertEquals(8, unchanged.partitionCount());

        String countedQueue = "q-counted-" + UUID.randomUUID();
        TaskQueueMetadata counted =
                store.getOrCreateTaskQueue(namespaceId, countedQueue, 8, t0);
        assertEquals(8, counted.partitionCount());
        TaskQueueMetadata countedAgain =
                store.getOrCreateTaskQueue(namespaceId, countedQueue, 16, t0.plusSeconds(1));
        assertEquals(8, countedAgain.partitionCount());
        assertThrows(
                io.fuseflow.persistence.spi.StoreException.InvalidArgument.class,
                () -> store.getOrCreateTaskQueue(namespaceId, "q-bad", 0, t0));
        assertThrows(
                io.fuseflow.persistence.spi.StoreException.InvalidArgument.class,
                () -> store.getOrCreateTaskQueue(namespaceId, "q-bad", 65, t0));
    }

    @Test
    void requestIdRecordsKeepFirstValueWithoutTtl() {
        MetadataStore store = metadataStore();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        RequestIdRecord record = new RequestIdRecord(namespaceId, "wf-1", "req-1", runId, now());
        store.putRequestIdRecord(record);
        RequestIdRecord fetched = store.getRequestIdRecord(namespaceId, "wf-1", "req-1");
        assertNotNull(fetched);
        assertEquals(runId, fetched.runId());
        assertEquals(record.createdAt().toEpochMilli(), fetched.createdAt().toEpochMilli());

        // Second put with a different run id keeps the first record. Records have no TTL.
        store.putRequestIdRecord(
                new RequestIdRecord(namespaceId, "wf-1", "req-1", UUID.randomUUID(), now()));
        assertEquals(runId, store.getRequestIdRecord(namespaceId, "wf-1", "req-1").runId());
        assertNull(store.getRequestIdRecord(namespaceId, "wf-1", "req-missing"));
    }

    // -------------------------------------------------------------- Execution

    @Test
    void clusterTopologyCreationAndPlacementReads() {
        MetadataStore store = metadataStore();
        assertNull(store.getClusterMetadata());
        Instant createdAt = now();
        ShardGroup group =
                new ShardGroup(
                        "exec-1",
                        "local",
                        ShardRing.DEFAULT_WEIGHT,
                        ShardGroup.Status.ACTIVE,
                        createdAt);
        int shardCount = new ShardMap(256).shardCount();
        ClusterMetadata created =
                ClusterBootstrap.ensureInitialized(store, shardCount, List.of(group), createdAt);
        assertNotNull(created.clusterId());
        assertEquals(256, created.shardCount());
        assertEquals(1L, created.ringVersion());
        assertEquals("6", created.schemaVersion());

        // A second call keeps the existing cluster and does not add another group.
        ClusterMetadata again =
                ClusterBootstrap.ensureInitialized(
                        store,
                        shardCount,
                        List.of(
                                new ShardGroup(
                                        "exec-2",
                                        "other",
                                        ShardRing.DEFAULT_WEIGHT,
                                        ShardGroup.Status.ACTIVE,
                                        createdAt.plusSeconds(1))),
                        createdAt.plusSeconds(1));
        assertEquals(created.clusterId(), again.clusterId());
        assertEquals(1L, again.ringVersion());
        assertEquals(created.clusterId(), store.getClusterMetadata().clusterId());

        List<ShardGroup> groups = store.listShardGroups();
        assertEquals(1, groups.size());
        assertEquals("exec-1", groups.get(0).groupId());
        assertEquals(ShardRing.DEFAULT_WEIGHT, groups.get(0).weight());
        assertEquals(ShardGroup.Status.ACTIVE, groups.get(0).status());

        List<ShardPlacement> placements = store.listShardPlacements();
        assertEquals(256, placements.size());
        assertTrue(
                placements.stream()
                        .allMatch(
                                placement ->
                                        "exec-1".equals(placement.groupId())
                                                && placement.status() == ShardPlacement.Status.ACTIVE
                                                && placement.version() == 1L));
        ShardPlacement single = store.getShardPlacement(42);
        assertNotNull(single);
        assertEquals(42, single.shardId());
        assertEquals("exec-1", single.groupId());
        assertNull(store.getShardPlacement(1000));
    }

    @Test
    void shardClaimRenewAndRelease() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        assertNull(store.getShardState(shardId));
        ShardState claimed = claim(shardId, "owner-a");
        assertEquals(1L, claimed.rangeId());
        assertEquals("owner-a", claimed.ownerId());
        assertNotNull(claimed.leaseExpiresAt());

        assertNull(store.claimShard(shardId, "owner-b", Duration.ofSeconds(20)));
        assertEquals(
                1,
                store.renewShards("owner-a", List.of(new ShardLease(shardId, 1L)), Duration.ofSeconds(20)));
        assertEquals(
                0,
                store.renewShards("owner-b", List.of(new ShardLease(shardId, 1L)), Duration.ofSeconds(20)));
        assertFalse(store.releaseShard(shardId, "owner-b", 1L));
        assertTrue(store.releaseShard(shardId, "owner-a", 1L));
        assertNull(store.getShardState(shardId).ownerId());

        ShardState reclaimed = store.claimShard(shardId, "owner-b", Duration.ofSeconds(20));
        assertNotNull(reclaimed);
        assertEquals(2L, reclaimed.rangeId());
        assertEquals("owner-b", reclaimed.ownerId());
    }

    @Test
    void staleOwnerWriteIsFenced() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardState first = claim(shardId, "owner-a");
        CreateExecutionResult created =
                store.createExecution(
                        startRequest(shardId, first.rangeId(), namespaceId, "wf-fence", runId).build());
        assertEquals(CreateOutcome.CREATED, created.outcome());

        store.releaseShard(shardId, "owner-a", first.rangeId());
        ShardState second = claim(shardId, "owner-b");
        assertEquals(2L, second.rangeId());

        // Old owner writes with stale range id 1.
        ExecutionUpdateRequest staleUpdate =
                ExecutionUpdateRequest.builder()
                        .shardId(shardId)
                        .rangeId(first.rangeId())
                        .namespaceId(namespaceId)
                        .workflowId("wf-fence")
                        .runId(runId)
                        .expectedNextEventId(2)
                        .expectedRecordVersion(0)
                        .events(List.of(event(2, "WorkflowTaskScheduled")))
                        .build();
        assertThrows(StoreException.Fenced.class, () -> store.updateExecution(staleUpdate));

        ExecutionLoad loaded = store.loadExecution(shardId, namespaceId, "wf-fence", runId);
        assertEquals(2, loaded.execution().nextEventId());
        assertEquals(0L, loaded.execution().dbRecordVersion());
        assertEquals(1, loaded.events().size());

        // New owner write succeeds.
        ExecutionUpdateRequest validUpdate =
                ExecutionUpdateRequest.builder()
                        .shardId(shardId)
                        .rangeId(second.rangeId())
                        .namespaceId(namespaceId)
                        .workflowId("wf-fence")
                        .runId(runId)
                        .expectedNextEventId(2)
                        .expectedRecordVersion(0)
                        .events(List.of(event(2, "WorkflowTaskScheduled")))
                        .build();
        ExecutionUpdateResult result = store.updateExecution(validUpdate);
        assertEquals(3, result.nextEventId());
        assertEquals(1L, result.recordVersion());
    }

    @Test
    void createLoadAndCurrentPointer() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        assertNull(store.getCurrentExecution(shardId, namespaceId, "wf-1"));

        ShardTask task =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.VISIBILITY)
                        .type("UpsertStarted")
                        .namespaceId(namespaceId)
                        .workflowId("wf-1")
                        .runId(runId)
                        .visibilityTime(now())
                        .payloadJson("{\"k\":\"v\"}")
                        .build();
        CreateExecutionResult result =
                store.createExecution(
                        startRequest(shardId, state.rangeId(), namespaceId, "wf-1", runId)
                                .memoJson("{\"memo\":1}")
                                .searchAttributesJson("{\"attr\":\"v\"}")
                                .retentionDays(30)
                                .tasks(List.of(task))
                                .build());
        assertEquals(CreateOutcome.CREATED, result.outcome());
        assertEquals(runId, result.runId());
        assertEquals(2L, result.nextEventId());
        assertEquals(0L, result.recordVersion());

        CurrentExecution current = store.getCurrentExecution(shardId, namespaceId, "wf-1");
        assertNotNull(current);
        assertEquals(runId, current.runId());
        assertEquals(WorkflowStatus.RUNNING, current.status());

        ExecutionLoad loaded = store.loadExecution(shardId, namespaceId, "wf-1", runId);
        assertNotNull(loaded);
        assertEquals("OrderWorkflow", loaded.execution().workflowType());
        assertEquals("orders", loaded.execution().taskQueue());
        assertEquals(2L, loaded.execution().nextEventId());
        assertEquals(json("{\"memo\":1}"), json(loaded.execution().memoJson()));
        assertEquals(json("{\"attr\":\"v\"}"), json(loaded.execution().searchAttributesJson()));
        assertEquals(30, loaded.execution().retentionDays());
        assertNull(loaded.snapshot());
        assertEquals(1, loaded.events().size());
        assertEquals(1L, loaded.events().get(0).eventId());
        assertNull(store.loadExecution(shardId, namespaceId, "wf-1", UUID.randomUUID()));

        List<ShardTask> polled =
                store.pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.VISIBILITY), now(), 10);
        assertEquals(1, polled.size());
        assertEquals(1, polled.get(0).attempt());
    }

    @Test
    void conflictAndReusePolicies() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        long rangeId = state.rangeId();

        UUID run1 = UUID.randomUUID();
        CreateExecutionResult first =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, "wf-policy", run1).build());
        assertEquals(CreateOutcome.CREATED, first.outcome());

        assertThrows(
                StoreException.AlreadyExists.class,
                () ->
                        store.createExecution(
                                startRequest(shardId, rangeId, namespaceId, "wf-policy", UUID.randomUUID())
                                        .conflictPolicy(ConflictPolicy.FAIL)
                                        .build()));

        CreateExecutionResult existing =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, "wf-policy", UUID.randomUUID())
                                .conflictPolicy(ConflictPolicy.USE_EXISTING)
                                .build());
        assertEquals(CreateOutcome.EXISTING, existing.outcome());
        assertEquals(run1, existing.runId());

        ExecutionLoad run1Load = store.loadExecution(shardId, namespaceId, "wf-policy", run1);
        assertEquals(2L, run1Load.execution().nextEventId());
        HistoryEvent terminateEvent =
                new HistoryEvent(
                        2,
                        now(),
                        "WorkflowExecutionTerminated",
                        "{\"reason\":\"conflict\"}");
        ShardTask closeVisibilityTask =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.VISIBILITY)
                        .type("VisibilityUpsert")
                        .namespaceId(namespaceId)
                        .workflowId("wf-policy")
                        .runId(run1)
                        .visibilityTime(now())
                        .payloadJson("{}")
                        .createdAt(now())
                        .dedupeKey("vis:" + run1 + ":close:2")
                        .build();
        ExistingRunTermination termination =
                new ExistingRunTermination(
                        run1,
                        run1Load.execution().nextEventId(),
                        run1Load.execution().dbRecordVersion(),
                        terminateEvent,
                        new ExecutionSnapshot(2, "{}", now()),
                        List.of(closeVisibilityTask));
        UUID run2 = UUID.randomUUID();
        CreateExecutionResult terminated =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, "wf-policy", run2)
                                .conflictPolicy(ConflictPolicy.TERMINATE_EXISTING)
                                .terminateExisting(termination)
                                .build());
        assertEquals(CreateOutcome.CREATED, terminated.outcome());
        assertEquals(run2, store.getCurrentExecution(shardId, namespaceId, "wf-policy").runId());
        ExecutionLoad closedRun1 = store.loadExecution(shardId, namespaceId, "wf-policy", run1);
        assertEquals(WorkflowStatus.TERMINATED, closedRun1.execution().status());
        assertEquals(3L, closedRun1.execution().nextEventId());
        assertNotNull(closedRun1.snapshot());
        List<HistoryEvent> run1History =
                store.getHistory(shardId, namespaceId, "wf-policy", run1, 1, 10, 100_000);
        assertEquals(2, run1History.size());
        assertEquals("WorkflowExecutionTerminated", run1History.get(1).eventType());
        List<ShardTask> closeTasks =
                store.pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.VISIBILITY), now(), 10);
        assertTrue(closeTasks.stream().anyMatch(task -> run1.equals(task.runId())));

        // Close run2 as FAILED.
        store.updateExecution(
                ExecutionUpdateRequest.builder()
                        .shardId(shardId)
                        .rangeId(rangeId)
                        .namespaceId(namespaceId)
                        .workflowId("wf-policy")
                        .runId(run2)
                        .expectedNextEventId(2)
                        .expectedRecordVersion(0)
                        .closeStatus(WorkflowStatus.FAILED)
                        .closeTime(now())
                        .build());

        assertThrows(
                StoreException.AlreadyExists.class,
                () ->
                        store.createExecution(
                                startRequest(shardId, rangeId, namespaceId, "wf-policy", UUID.randomUUID())
                                        .reusePolicy(ReusePolicy.REJECT_DUPLICATE)
                                        .build()));

        UUID run3 = UUID.randomUUID();
        CreateExecutionResult failedOnly =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, "wf-policy", run3)
                                .reusePolicy(ReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY)
                                .build());
        assertEquals(CreateOutcome.CREATED, failedOnly.outcome());

        // Close run3 as COMPLETED; FAILED_ONLY must now reject.
        store.updateExecution(
                ExecutionUpdateRequest.builder()
                        .shardId(shardId)
                        .rangeId(rangeId)
                        .namespaceId(namespaceId)
                        .workflowId("wf-policy")
                        .runId(run3)
                        .expectedNextEventId(2)
                        .expectedRecordVersion(0)
                        .closeStatus(WorkflowStatus.COMPLETED)
                        .build());
        assertThrows(
                StoreException.AlreadyExists.class,
                () ->
                        store.createExecution(
                                startRequest(shardId, rangeId, namespaceId, "wf-policy", UUID.randomUUID())
                                        .reusePolicy(ReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY)
                                        .build()));

        UUID run4 = UUID.randomUUID();
        CreateExecutionResult allowDuplicate =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, "wf-policy", run4)
                                .reusePolicy(ReusePolicy.ALLOW_DUPLICATE)
                                .build());
        assertEquals(CreateOutcome.CREATED, allowDuplicate.outcome());
    }

    @Test
    void createExecutionDeduplicatesRequestIdAtomically() {
        ExecutionStore store = executionStore();
        MetadataStore metadata = metadataStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        long rangeId = state.rangeId();
        String workflowId = "wf-request-id";
        UUID run1 = UUID.randomUUID();

        CreateExecutionResult first =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, workflowId, run1)
                                .requestId("req-1")
                                .build());
        assertEquals(CreateOutcome.CREATED, first.outcome());

        // Duplicate request ID wins over the conflict policy and returns the recorded run.
        CreateExecutionResult duplicate =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, workflowId, UUID.randomUUID())
                                .requestId("req-1")
                                .conflictPolicy(ConflictPolicy.FAIL)
                                .build());
        assertEquals(CreateOutcome.EXISTING, duplicate.outcome());
        assertEquals(run1, duplicate.runId());
        assertEquals(run1, metadata.getRequestIdRecord(namespaceId, workflowId, "req-1").runId());

        // A failed conflict check must roll back the request ID insert.
        assertThrows(
                StoreException.AlreadyExists.class,
                () ->
                        store.createExecution(
                                startRequest(shardId, rangeId, namespaceId, workflowId, UUID.randomUUID())
                                        .requestId("req-2")
                                        .conflictPolicy(ConflictPolicy.FAIL)
                                        .build()));
        assertNull(metadata.getRequestIdRecord(namespaceId, workflowId, "req-2"));

        // A record whose run no longer exists is replaced by a new run.
        String orphanWorkflow = "wf-request-id-orphan";
        metadata.putRequestIdRecord(
                new RequestIdRecord(
                        namespaceId,
                        orphanWorkflow,
                        "req-orphan",
                        UUID.randomUUID(),
                        now().minusSeconds(100)));
        UUID newRun = UUID.randomUUID();
        CreateExecutionResult orphan =
                store.createExecution(
                        startRequest(shardId, rangeId, namespaceId, orphanWorkflow, newRun)
                                .requestId("req-orphan")
                                .build());
        assertEquals(CreateOutcome.CREATED, orphan.outcome());
        assertEquals(
                newRun,
                metadata.getRequestIdRecord(namespaceId, orphanWorkflow, "req-orphan").runId());
    }

    @Test
    void failedShardTaskIsNotPolled() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardTask task =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type("Poison")
                        .namespaceId(namespaceId)
                        .workflowId("wf-failed-task")
                        .runId(runId)
                        .visibilityTime(now())
                        .build();
        List<ShardTask> appended = store.appendShardTasks(shardId, List.of(task));
        List<ShardTask> polled =
                store.pollShardTasks(
                        shardId, java.util.Set.of(ShardTaskKind.TRANSFER), now(), 10);
        assertEquals(1, polled.size());
        store.failShardTask(shardId, appended.get(0).taskId());
        assertTrue(
                store.pollShardTasks(
                                shardId,
                                java.util.Set.of(ShardTaskKind.TRANSFER),
                                now().plusSeconds(3600),
                                10)
                        .isEmpty());
    }

    @Test
    void updateConflictAndValidationAreAtomic() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        store.createExecution(
                startRequest(shardId, state.rangeId(), namespaceId, "wf-update", runId)
                        .events(List.of(event(1, "A"), event(2, "B")))
                        .build());

        ExecutionUpdateResult firstUpdate =
                store.updateExecution(
                        ExecutionUpdateRequest.builder()
                                .shardId(shardId)
                                .rangeId(state.rangeId())
                                .namespaceId(namespaceId)
                                .workflowId("wf-update")
                                .runId(runId)
                                .expectedNextEventId(3)
                                .expectedRecordVersion(0)
                                .events(List.of(event(3, "C"), event(4, "D")))
                                .tasks(
                                        List.of(
                                                ShardTask.builder()
                                                        .shardId(shardId)
                                                        .kind(ShardTaskKind.TRANSFER)
                                                        .type("Task")
                                                        .namespaceId(namespaceId)
                                                        .workflowId("wf-update")
                                                        .runId(runId)
                                                        .build()))
                                .snapshot(new ExecutionSnapshot(4, "{\"state\":1}", now()))
                                .build());
        assertEquals(5, firstUpdate.nextEventId());
        assertEquals(1L, firstUpdate.recordVersion());

        // Wrong record version.
        assertThrows(
                StoreException.Conflict.class,
                () ->
                        store.updateExecution(
                                ExecutionUpdateRequest.builder()
                                        .shardId(shardId)
                                        .rangeId(state.rangeId())
                                        .namespaceId(namespaceId)
                                        .workflowId("wf-update")
                                        .runId(runId)
                                        .expectedNextEventId(5)
                                        .expectedRecordVersion(0)
                                        .events(List.of(event(5, "E")))
                                        .build()));

        // Right version, wrong next event id.
        assertThrows(
                StoreException.Conflict.class,
                () ->
                        store.updateExecution(
                                ExecutionUpdateRequest.builder()
                                        .shardId(shardId)
                                        .rangeId(state.rangeId())
                                        .namespaceId(namespaceId)
                                        .workflowId("wf-update")
                                        .runId(runId)
                                        .expectedNextEventId(6)
                                        .expectedRecordVersion(1)
                                        .events(List.of(event(6, "E")))
                                        .build()));

        // Gap in events fails validation and leaves no partial write.
        assertThrows(
                StoreException.InvalidArgument.class,
                () ->
                        store.updateExecution(
                                ExecutionUpdateRequest.builder()
                                        .shardId(shardId)
                                        .rangeId(state.rangeId())
                                        .namespaceId(namespaceId)
                                        .workflowId("wf-update")
                                        .runId(runId)
                                        .expectedNextEventId(5)
                                        .expectedRecordVersion(1)
                                        .events(List.of(event(6, "E")))
                                        .tasks(
                                                List.of(
                                                        ShardTask.builder()
                                                                .shardId(shardId)
                                                                .kind(ShardTaskKind.TRANSFER)
                                                                .type("ShouldNotExist")
                                                                .namespaceId(namespaceId)
                                                                .workflowId("wf-update")
                                                                .runId(runId)
                                                                .build()))
                                        .snapshot(new ExecutionSnapshot(6, "{\"state\":\"bad\"}", now()))
                                        .build()));

        ExecutionLoad loaded = store.loadExecution(shardId, namespaceId, "wf-update", runId);
        assertEquals(5, loaded.execution().nextEventId());
        assertEquals(1L, loaded.execution().dbRecordVersion());
        assertNotNull(loaded.snapshot());
        assertEquals(4L, loaded.snapshot().snapshotEventId());
        assertEquals(json("{\"state\":1}"), json(loaded.snapshot().stateJson()));
        assertThrows(
                StoreException.NotFound.class,
                () ->
                        store.updateExecution(
                                ExecutionUpdateRequest.builder()
                                        .shardId(shardId)
                                        .rangeId(state.rangeId())
                                        .namespaceId(namespaceId)
                                        .workflowId("wf-update")
                                        .runId(UUID.randomUUID())
                                        .expectedNextEventId(1)
                                        .expectedRecordVersion(0)
                                        .build()));

        List<ShardTask> transferTasks =
                store.pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.TRANSFER), now(), 10);
        assertEquals(1, transferTasks.size());
        assertEquals("Task", transferTasks.get(0).type());
    }

    @Test
    void snapshotReplacesOlderSnapshot() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        store.createExecution(
                startRequest(shardId, state.rangeId(), namespaceId, "wf-snap", runId).build());
        store.updateExecution(
                ExecutionUpdateRequest.builder()
                        .shardId(shardId)
                        .rangeId(state.rangeId())
                        .namespaceId(namespaceId)
                        .workflowId("wf-snap")
                        .runId(runId)
                        .expectedNextEventId(2)
                        .expectedRecordVersion(0)
                        .events(List.of(event(2, "B")))
                        .snapshot(new ExecutionSnapshot(2, "{\"v\":1}", now()))
                        .build());
        store.updateExecution(
                ExecutionUpdateRequest.builder()
                        .shardId(shardId)
                        .rangeId(state.rangeId())
                        .namespaceId(namespaceId)
                        .workflowId("wf-snap")
                        .runId(runId)
                        .expectedNextEventId(3)
                        .expectedRecordVersion(1)
                        .events(List.of(event(3, "C")))
                        .snapshot(new ExecutionSnapshot(3, "{\"v\":2}", now()))
                        .build());
        ExecutionLoad loaded = store.loadExecution(shardId, namespaceId, "wf-snap", runId);
        assertEquals(3L, loaded.snapshot().snapshotEventId());
        assertEquals(json("{\"v\":2}"), json(loaded.snapshot().stateJson()));
        assertTrue(loaded.events().isEmpty());
    }

    @Test
    void historyPagingByBytesAndRange() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        List<HistoryEvent> events = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            events.add(
                    new HistoryEvent(i, now(), "Type", "{\"payload\":\"" + "x".repeat(100) + i + "\"}"));
        }
        store.createExecution(
                startRequest(shardId, state.rangeId(), namespaceId, "wf-history", runId)
                        .events(events)
                        .build());

        List<HistoryEvent> ranged =
                store.getHistory(shardId, namespaceId, "wf-history", runId, 2, 4, 10_000);
        assertEquals(List.of(2L, 3L, 4L), ranged.stream().map(HistoryEvent::eventId).toList());

        List<HistoryEvent> page =
                store.getHistory(shardId, namespaceId, "wf-history", runId, 1, 5, 130);
        assertEquals(1, page.size());
        assertEquals(1L, page.get(0).eventId());

        List<HistoryEvent> all =
                store.getHistory(shardId, namespaceId, "wf-history", runId, 1, 5, 10_000);
        assertEquals(5, all.size());
        assertEquals("Type", all.get(0).eventType());
    }

    @Test
    void shardTaskPollCompleteRetryAndDedupe() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        Instant future = now().plusSeconds(300);
        ShardTask transfer =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type("AddWorkflowTask")
                        .namespaceId(namespaceId)
                        .workflowId("wf-tasks")
                        .runId(runId)
                        .visibilityTime(now())
                        .dedupeKey("transfer-1")
                        .build();
        ShardTask timer =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TIMER)
                        .type("UserTimer")
                        .namespaceId(namespaceId)
                        .workflowId("wf-tasks")
                        .runId(runId)
                        .visibilityTime(future)
                        .build();
        store.createExecution(
                startRequest(shardId, state.rangeId(), namespaceId, "wf-tasks", runId)
                        .tasks(List.of(transfer, timer))
                        .build());

        List<ShardTask> claimedTransfer =
                store.pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.TRANSFER), now(), 10);
        assertEquals(1, claimedTransfer.size());
        assertEquals("AddWorkflowTask", claimedTransfer.get(0).type());
        assertEquals(1, claimedTransfer.get(0).attempt());

        // Timer with future visibility time is not ready yet.
        assertTrue(
                store.pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.TIMER), now(), 10).isEmpty());
        assertEquals(
                1, store.pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.TIMER), future, 10).size());

        // Retry with a future visibility time.
        long taskId = claimedTransfer.get(0).taskId();
        Instant retryAt = now().plusSeconds(60);
        store.completeShardTask(shardId, taskId, retryAt);
        assertTrue(
                store
                        .pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.TRANSFER), now(), 10)
                        .isEmpty());
        List<ShardTask> retried =
                store.pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.TRANSFER), retryAt, 10);
        assertEquals(1, retried.size());
        assertEquals(2, retried.get(0).attempt());

        store.completeShardTask(shardId, taskId, null);
        assertTrue(
                store
                        .pollShardTasks(shardId, java.util.Set.of(ShardTaskKind.TRANSFER), retryAt, 10)
                        .isEmpty());

        // Standalone append with the same dedupe key is idempotent.
        ShardTask standalone =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.TRANSFER)
                        .type("Standalone")
                        .namespaceId(namespaceId)
                        .workflowId("wf-tasks")
                        .runId(runId)
                        .dedupeKey("same-key")
                        .build();
        List<ShardTask> firstAppend = store.appendShardTasks(shardId, List.of(standalone));
        List<ShardTask> secondAppend = store.appendShardTasks(shardId, List.of(standalone));
        assertEquals(1, firstAppend.size());
        assertEquals(1, secondAppend.size());
        assertEquals(firstAppend.get(0).taskId(), secondAppend.get(0).taskId());

        // Tasks without a dedupe key are always inserted.
        ShardTask noKey =
                ShardTask.builder()
                        .shardId(shardId)
                        .kind(ShardTaskKind.REPLICATION)
                        .type("Replicate")
                        .namespaceId(namespaceId)
                        .workflowId("wf-tasks")
                        .runId(runId)
                        .build();
        assertEquals(1, store.appendShardTasks(shardId, List.of(noKey)).size());
        assertEquals(1, store.appendShardTasks(shardId, List.of(noKey)).size());
    }

    @Test
    void retentionDeletePartialAndFull() {
        ExecutionStore store = executionStore();
        int shardId = newShard();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        ShardState state = claim(shardId, "owner");
        store.createExecution(
                startRequest(shardId, state.rangeId(), namespaceId, "wf-retention", runId)
                        .events(List.of(event(1, "A"), event(2, "B"), event(3, "C")))
                        .build());

        int deletedPartial = store.deleteExecutionData(shardId, namespaceId, "wf-retention", runId, 2L);
        assertEquals(2, deletedPartial);
        ExecutionLoad afterPartial = store.loadExecution(shardId, namespaceId, "wf-retention", runId);
        assertEquals(1, afterPartial.events().size());
        assertEquals(3L, afterPartial.events().get(0).eventId());

        int deletedFull = store.deleteExecutionData(shardId, namespaceId, "wf-retention", runId, null);
        assertEquals(1, deletedFull);
        assertNull(store.loadExecution(shardId, namespaceId, "wf-retention", runId));
        assertNull(store.getCurrentExecution(shardId, namespaceId, "wf-retention"));
    }

    // ------------------------------------------------------------- Task store

    @Test
    void partitionClaimRenewAndRelease() {
        TaskStore store = taskStore();
        UUID namespaceId = UUID.randomUUID();
        String queue = "q-" + UUID.randomUUID();
        String partitionKey = "normal:0";
        assertNull(store.getPartition(namespaceId, queue, partitionKey));

        Partition claimed =
                store.claimPartition(namespaceId, queue, partitionKey, "owner-a", Duration.ofSeconds(20));
        assertNotNull(claimed);
        assertEquals(1L, claimed.rangeId());
        assertEquals("owner-a", claimed.ownerId());

        assertNull(
                store.claimPartition(namespaceId, queue, partitionKey, "owner-b", Duration.ofSeconds(20)));
        assertEquals(
                1,
                store.renewPartitions(
                        "owner-a",
                        List.of(new PartitionLease(namespaceId, queue, partitionKey, 1L)),
                        Duration.ofSeconds(20)));
        assertEquals(
                0,
                store.renewPartitions(
                        "owner-b",
                        List.of(new PartitionLease(namespaceId, queue, partitionKey, 1L)),
                        Duration.ofSeconds(20)));
        assertFalse(store.releasePartition(namespaceId, queue, partitionKey, "owner-b", 1L));
        assertTrue(store.releasePartition(namespaceId, queue, partitionKey, "owner-a", 1L));
        assertNull(store.getPartition(namespaceId, queue, partitionKey).ownerId());

        Partition reclaimed =
                store.claimPartition(namespaceId, queue, partitionKey, "owner-b", Duration.ofSeconds(20));
        assertNotNull(reclaimed);
        assertEquals(2L, reclaimed.rangeId());
        assertEquals("owner-b", reclaimed.ownerId());
    }

    @Test
    void idempotentEnqueuePollAckAndExpire() {
        TaskStore store = taskStore();
        UUID namespaceId = UUID.randomUUID();
        String queue = "q-" + UUID.randomUUID();
        String partitionKey = "normal:0";
        UUID taskId = UUID.randomUUID();
        Partition claimed =
                store.claimPartition(
                        namespaceId, queue, partitionKey, "owner-a", Duration.ofSeconds(20));
        assertNotNull(claimed);
        long rangeId = claimed.rangeId();
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(namespaceId)
                        .queueName(queue)
                        .partitionKey(partitionKey)
                        .taskId(taskId)
                        .kind(MatchingTaskKind.WORKFLOW)
                        .routingKey("wf-1")
                        .payloadJson("{\"task\":1}")
                        .createdAt(now())
                        .build();
        store.enqueue(task, rangeId);
        store.enqueue(task, rangeId);
        assertThrows(
                StoreException.Fenced.class,
                () -> store.enqueue(task, rangeId + 100));
        BacklogStats initial = store.backlogStats(namespaceId, queue, partitionKey);
        assertEquals(1, initial.readyCount());
        assertEquals(0, initial.dispatchedCount());
        assertNotNull(initial.oldestReadyAt());

        List<MatchingTask> polled =
                store.poll(namespaceId, queue, partitionKey, rangeId, MatchingTaskKind.WORKFLOW, 1, Duration.ofSeconds(1));
        assertEquals(1, polled.size());
        assertEquals(taskId, polled.get(0).taskId());
        assertEquals(MatchingTask.MatchingTaskState.DISPATCHED, polled.get(0).state());
        assertNotNull(polled.get(0).deliveryLeaseExpiresAt());
        assertTrue(
                store.poll(namespaceId, queue, partitionKey, rangeId, MatchingTaskKind.WORKFLOW, 1, Duration.ofSeconds(1))
                        .isEmpty());

        BacklogStats dispatched = store.backlogStats(namespaceId, queue, partitionKey);
        assertEquals(0, dispatched.readyCount());
        assertEquals(1, dispatched.dispatchedCount());

        // Not expired yet.
        assertEquals(
                0,
                store.expireDispatched(
                        namespaceId, queue, partitionKey, rangeId, now().minusSeconds(10)));
        assertEquals(
                1,
                store.expireDispatched(
                        namespaceId, queue, partitionKey, rangeId, now().plusSeconds(60)));
        assertEquals(1, store.backlogStats(namespaceId, queue, partitionKey).readyCount());

        List<MatchingTask> repolled =
                store.poll(namespaceId, queue, partitionKey, rangeId, MatchingTaskKind.WORKFLOW, 1, Duration.ofSeconds(1));
        assertEquals(1, repolled.size());
        assertTrue(store.ack(namespaceId, queue, partitionKey, taskId, rangeId));
        assertFalse(store.ack(namespaceId, queue, partitionKey, taskId, rangeId));
        BacklogStats empty = store.backlogStats(namespaceId, queue, partitionKey);
        assertEquals(0, empty.readyCount());
        assertEquals(0, empty.dispatchedCount());
        assertNull(empty.oldestReadyAt());
    }

    @Test
    void readyBacklogCapIsEnforced() {
        TaskStore store = taskStoreWithBacklogCap(2);
        UUID namespaceId = UUID.randomUUID();
        String queue = "q-" + UUID.randomUUID();
        String partitionKey = "normal:0";
        Partition claimed =
                store.claimPartition(
                        namespaceId, queue, partitionKey, "owner-a", Duration.ofSeconds(20));
        assertNotNull(claimed);
        long rangeId = claimed.rangeId();
        MatchingTask first = newTask(namespaceId, queue, partitionKey, UUID.randomUUID());
        MatchingTask second = newTask(namespaceId, queue, partitionKey, UUID.randomUUID());
        MatchingTask third = newTask(namespaceId, queue, partitionKey, UUID.randomUUID());
        store.enqueue(first, rangeId);
        store.enqueue(second, rangeId);
        assertThrows(
                StoreException.ResourceExhausted.class,
                () -> store.enqueue(third, rangeId));
        // Duplicate of an existing task is still idempotent at the cap.
        store.enqueue(first, rangeId);
        assertEquals(2, store.backlogStats(namespaceId, queue, partitionKey).readyCount());
    }

    @Test
    void deliveryLeaseUsesTaskPayloadWhenPresent() {
        TaskStore store = taskStore();
        UUID namespaceId = UUID.randomUUID();
        String queue = "q-" + UUID.randomUUID();
        String partitionKey = "normal:0";
        Partition claimed =
                store.claimPartition(
                        namespaceId, queue, partitionKey, "owner-a", Duration.ofSeconds(20));
        assertNotNull(claimed);
        long rangeId = claimed.rangeId();
        MatchingTask task =
                MatchingTask.builder()
                        .namespaceId(namespaceId)
                        .queueName(queue)
                        .partitionKey(partitionKey)
                        .taskId(UUID.randomUUID())
                        .kind(MatchingTaskKind.WORKFLOW)
                        .routingKey("wf-lease")
                        .payloadJson("{\"deliveryLeaseMs\":60000}")
                        .createdAt(now())
                        .build();
        store.enqueue(task, rangeId);
        List<MatchingTask> polled =
                store.poll(
                        namespaceId,
                        queue,
                        partitionKey,
                        rangeId,
                        MatchingTaskKind.WORKFLOW,
                        1,
                        Duration.ofSeconds(1));
        assertEquals(1, polled.size());
        assertEquals(
                0,
                store.expireDispatched(
                        namespaceId,
                        queue,
                        partitionKey,
                        rangeId,
                        now().plusSeconds(10)));
        assertEquals(
                1,
                store.expireDispatched(
                        namespaceId,
                        queue,
                        partitionKey,
                        rangeId,
                        now().plusSeconds(70)));
    }

    private static MatchingTask newTask(
            UUID namespaceId, String queue, String partitionKey, UUID id) {
        return MatchingTask.builder()
                .namespaceId(namespaceId)
                .queueName(queue)
                .partitionKey(partitionKey)
                .taskId(id)
                .kind(MatchingTaskKind.ACTIVITY)
                .routingKey("exec/act")
                .createdAt(now())
                .build();
    }

    // ------------------------------------------------------- Visibility store

    private static VisibilityRecord visibilityRecord(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String workflowType,
            String taskQueue,
            WorkflowStatus status,
            Instant startTime) {
        return VisibilityRecord.builder()
                .namespaceId(namespaceId)
                .workflowId(workflowId)
                .runId(runId)
                .workflowType(workflowType)
                .taskQueue(taskQueue)
                .status(status)
                .startTime(startTime)
                .updateTime(now())
                .build();
    }

    @Test
    void visibilityStartedClosedUpsertAndDelete() {
        VisibilityStore store = visibilityStore();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        Instant start = now();
        VisibilityRecord started =
                visibilityRecord(
                        namespaceId, "wf-1", runId, "OrderWorkflow", "orders", WorkflowStatus.RUNNING, start);
        store.recordStarted(started);
        store.recordStarted(started);
        assertEquals(1, store.count(namespaceId, VisibilityQuery.all()));

        VisibilityRecord closed =
                VisibilityRecord.builder()
                        .namespaceId(namespaceId)
                        .workflowId("wf-1")
                        .runId(runId)
                        .workflowType("OrderWorkflow")
                        .taskQueue("orders")
                        .status(WorkflowStatus.COMPLETED)
                        .startTime(start)
                        .closeTime(now())
                        .historyLength(7)
                        .updateTime(now())
                        .build();
        store.recordClosed(closed);
        store.recordClosed(closed);
        // A duplicate started update must not move a closed row back to RUNNING.
        store.recordStarted(started);

        VisibilityPage page =
                store.list(namespaceId, VisibilityQuery.all(), OrderBy.START_TIME_DESC, null, 10);
        assertEquals(1, page.items().size());
        VisibilityRecord row = page.items().get(0);
        assertEquals(WorkflowStatus.COMPLETED, row.status());
        assertEquals(7, row.historyLength());
        assertNotNull(row.closeTime());
        assertNull(page.nextPageToken());

        store.delete(namespaceId, "wf-1", runId);
        assertEquals(0, store.count(namespaceId, VisibilityQuery.all()));
        assertEquals(
                0,
                store
                        .list(namespaceId, VisibilityQuery.all(), OrderBy.START_TIME_DESC, null, 10)
                        .items()
                        .size());
    }

    @Test
    void visibilityQueryFiltersAndAttributes() {
        VisibilityStore store = visibilityStore();
        UUID namespaceId = UUID.randomUUID();
        Instant t1 = now().minusSeconds(30);
        Instant t2 = now().minusSeconds(20);
        Instant t3 = now().minusSeconds(10);
        UUID runA = UUID.randomUUID();
        UUID runB = UUID.randomUUID();
        UUID runC = UUID.randomUUID();
        store.recordStarted(
                visibilityRecord(
                        namespaceId, "wf-a", runA, "OrderWorkflow", "orders", WorkflowStatus.COMPLETED, t1));
        store.recordStarted(
                visibilityRecord(
                        namespaceId, "wf-b", runB, "OrderWorkflow", "orders", WorkflowStatus.RUNNING, t2));
        store.recordStarted(
                visibilityRecord(
                        namespaceId, "wf-c", runC, "PaymentWorkflow", "payments", WorkflowStatus.FAILED, t3));

        store.upsertSearchAttributes(
                namespaceId,
                "wf-a",
                runA,
                Map.of(
                        "region", AttributeValue.keyword("us"),
                        "amount", AttributeValue.intValue(100),
                        "priority", AttributeValue.bool(true),
                        "tag", AttributeValue.keywordList(List.of("x", "y"))));
        store.upsertSearchAttributes(
                namespaceId,
                "wf-b",
                runB,
                Map.of("region", AttributeValue.keyword("eu"), "amount", AttributeValue.intValue(50)));

        assertEquals(
                2,
                store.count(namespaceId, VisibilityQuery.builder().workflowType("OrderWorkflow").build()));
        assertEquals(
                1,
                store.count(
                        namespaceId, VisibilityQuery.builder().status(WorkflowStatus.COMPLETED).build()));
        assertEquals(
                1, store.count(namespaceId, VisibilityQuery.builder().taskQueue("payments").build()));
        assertEquals(2, store.count(namespaceId, VisibilityQuery.builder().startTimeFrom(t2).build()));
        assertEquals(
                1,
                store.count(
                        namespaceId,
                        VisibilityQuery.builder()
                                .attribute("region", AttributeOp.EQ, AttributeValue.keyword("us"))
                                .build()));
        assertEquals(
                2,
                store.count(
                        namespaceId,
                        VisibilityQuery.builder()
                                .attribute("amount", AttributeOp.GTE, AttributeValue.intValue(50))
                                .build()));
        assertEquals(
                1,
                store.count(
                        namespaceId,
                        VisibilityQuery.builder()
                                .attribute("priority", AttributeOp.EQ, AttributeValue.bool(true))
                                .build()));
        assertEquals(
                1,
                store.count(
                        namespaceId,
                        VisibilityQuery.builder()
                                .attribute("tag", AttributeOp.EQ, AttributeValue.keyword("x"))
                                .build()));
        assertEquals(
                0,
                store.count(
                        namespaceId,
                        VisibilityQuery.builder()
                                .attribute("amount", AttributeOp.GT, AttributeValue.intValue(100))
                                .build()));

        // Replace attributes idempotently.
        store.upsertSearchAttributes(
                namespaceId, "wf-a", runA, Map.of("region", AttributeValue.keyword("eu")));
        assertEquals(
                0,
                store.count(
                        namespaceId,
                        VisibilityQuery.builder()
                                .attribute("region", AttributeOp.EQ, AttributeValue.keyword("us"))
                                .build()));
        assertEquals(
                2,
                store.count(
                        namespaceId,
                        VisibilityQuery.builder()
                                .attribute("region", AttributeOp.EQ, AttributeValue.keyword("eu"))
                                .build()));

        // Namespace isolation.
        assertEquals(0, store.count(UUID.randomUUID(), VisibilityQuery.all()));
    }

    @Test
    void visibilityPaginationIsStableAndTokenIsBoundToQuery() {
        VisibilityStore store = visibilityStore();
        UUID namespaceId = UUID.randomUUID();
        List<String> createdIds = new ArrayList<>();
        Instant base = now().minusSeconds(100);
        for (int i = 1; i <= 5; i++) {
            String workflowId = "wf-" + i;
            createdIds.add(workflowId);
            Instant start = i <= 3 ? base : base.plusSeconds(i);
            store.recordStarted(
                    visibilityRecord(
                            namespaceId, workflowId, UUID.randomUUID(), "T", "q", WorkflowStatus.RUNNING, start));
        }

        VisibilityQuery query = VisibilityQuery.builder().workflowType("T").build();
        List<String> seen = new ArrayList<>();
        String token = null;
        int pages = 0;
        do {
            VisibilityPage page = store.list(namespaceId, query, OrderBy.START_TIME_DESC, token, 2);
            pages++;
            page.items().forEach(r -> seen.add(r.workflowId()));
            token = page.nextPageToken();
            assertTrue(pages <= 5, "Pagination did not terminate");
        } while (token != null);
        assertEquals(5, seen.size());
        assertEquals(5, seen.stream().distinct().count());
        assertEquals(List.of("wf-5", "wf-4"), seen.subList(0, 2));

        VisibilityPage firstNamePage =
                store.list(namespaceId, query, OrderBy.WORKFLOW_ID_ASC, null, 10);
        assertEquals(
                List.of("wf-1", "wf-2", "wf-3", "wf-4", "wf-5"),
                firstNamePage.items().stream().map(VisibilityRecord::workflowId).toList());

        VisibilityPage firstPage = store.list(namespaceId, query, OrderBy.START_TIME_DESC, null, 2);
        String pageToken = firstPage.nextPageToken();
        assertNotNull(pageToken);
        VisibilityQuery changed =
                VisibilityQuery.builder().workflowType("T").status(WorkflowStatus.RUNNING).build();
        assertThrows(
                StoreException.InvalidArgument.class,
                () -> store.list(namespaceId, changed, OrderBy.START_TIME_DESC, pageToken, 2));
        assertThrows(
                StoreException.InvalidArgument.class,
                () -> store.list(namespaceId, query, OrderBy.START_TIME_ASC, pageToken, 2));
        assertThrows(
                StoreException.InvalidArgument.class,
                () -> store.list(namespaceId, query, OrderBy.START_TIME_DESC, "bad-token", 2));
    }

    // ------------------------------------------------------------ Archival

    @Test
    void noopArchivalStore() {
        ArchivalStore store = new NoopArchivalStore();
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        assertThrows(
                io.fuseflow.persistence.spi.ArchivalException.class,
                () -> store.archiveHistory(
                        namespaceId, "default", null, "wf", runId, "{}".getBytes()));
        assertThrows(
                io.fuseflow.persistence.spi.ArchivalException.class,
                () -> store.archiveVisibility(
                        namespaceId,
                        "default",
                        null,
                        "wf",
                        runId,
                        visibilityRecord(
                                namespaceId,
                                "wf",
                                runId,
                                "T",
                                "q",
                                WorkflowStatus.COMPLETED,
                                now())));
        assertTrue(
                store.getArchivedHistory("s3://bucket/prefix/wf/" + runId + "/history.jsonl")
                        .isEmpty());
    }
}
