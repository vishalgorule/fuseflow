package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.persistence.spi.ArchivalException;
import io.fuseflow.persistence.spi.ArchivalStore;
import io.fuseflow.persistence.spi.NoopArchivalStore;
import io.fuseflow.persistence.spi.ShardMap;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.VisibilityRecord;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

class HistoryM5Test {

    private static final String QUEUE = "orders";
    private static final String WORKER = "worker-1";

    @Test
    void closedRunIsArchivedThenDeletedAndArchivedHistoryIsReadable() {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        FakeExecutionStore executionStore = new FakeExecutionStore();
        FakeMetadataStore metadataStore = new FakeMetadataStore();
        FakeArchivalStore archivalStore = new FakeArchivalStore();
        UUID namespaceId = UUID.randomUUID();
        metadataStore.createNamespace(archivalNamespace(namespaceId, "orders-ns"));
        HistoryEngine engine =
                new HistoryEngine(
                        executionStore,
                        metadataStore,
                        new FakeVisibilityStore(),
                        new FakeMatchingStub(),
                        new ShardMap(256),
                        "node-1",
                        Duration.ofSeconds(20),
                        clock,
                        archivalStore,
                        null,
                        Duration.ofSeconds(5));
        StartWorkflowResult started = start(engine, namespaceId, "wf-archive");
        completeWorkflow(engine, namespaceId, "wf-archive");
        assertNotNull(executionStore.loadExecution(shard(engine, namespaceId, "wf-archive"), namespaceId, "wf-archive", started.runId()));

        clock.advance(Duration.ofDays(31));
        for (int i = 0; i < 5; i++) {
            engine.processShardTasksOnce();
        }
        assertNull(
                executionStore.loadExecution(
                        shard(engine, namespaceId, "wf-archive"), namespaceId, "wf-archive", started.runId()));
        assertTrue(
                archivalStore.hasHistory(
                        namespaceId, "orders-ns", "wf-archive", started.runId()));
        assertNotNull(metadataStore.getArchiveIndex(namespaceId, "wf-archive", started.runId()));

        WorkflowHistory archived =
                engine.getHistory(namespaceId, "wf-archive", started.runId(), 1, 1_000_000);
        assertTrue(archived.archived());
        assertFalse(archived.events().isEmpty());
        assertEquals(EventTypes.WORKFLOW_EXECUTION_STARTED, archived.events().get(0).eventType());
    }

    @Test
    void archiveFailurePostponesDeleteAndRaisesAlertThenRecovers() {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        FakeExecutionStore executionStore = new FakeExecutionStore();
        FakeMetadataStore metadataStore = new FakeMetadataStore();
        FakeArchivalStore archivalStore = new FakeArchivalStore();
        archivalStore.fail = true;
        UUID namespaceId = UUID.randomUUID();
        metadataStore.createNamespace(archivalNamespace(namespaceId, "orders-fail"));
        HistoryEngine engine =
                new HistoryEngine(
                        executionStore,
                        metadataStore,
                        new FakeVisibilityStore(),
                        new FakeMatchingStub(),
                        new ShardMap(256),
                        "node-1",
                        Duration.ofSeconds(20),
                        clock,
                        archivalStore,
                        null,
                        Duration.ofSeconds(5));
        StartWorkflowResult started = start(engine, namespaceId, "wf-c15");
        completeWorkflow(engine, namespaceId, "wf-c15");
        int shard = shard(engine, namespaceId, "wf-c15");
        clock.advance(Duration.ofDays(31));
        engine.processShardTasksOnce();

        assertNotNull(executionStore.loadExecution(shard, namespaceId, "wf-c15", started.runId()));
        assertTrue(engine.activeAlerts().isEmpty());
        clock.advance(Duration.ofSeconds(6));
        assertEquals(1, engine.activeAlerts().size());
        assertEquals(started.runId(), engine.activeAlerts().get(0).runId());

        archivalStore.fail = false;
        clock.advance(Duration.ofMinutes(2));
        for (int i = 0; i < 10; i++) {
            engine.processShardTasksOnce();
        }
        assertNull(executionStore.loadExecution(shard, namespaceId, "wf-c15", started.runId()));
        assertTrue(engine.activeAlerts().isEmpty());
        assertTrue(
                archivalStore.hasHistory(
                        namespaceId, "orders-fail", "wf-c15", started.runId()));
    }

    @Test
    void visibilityOnlyArchivalWritesIndexWithoutHistory() {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        FakeExecutionStore executionStore = new FakeExecutionStore();
        FakeMetadataStore metadataStore = new FakeMetadataStore();
        FakeArchivalStore archivalStore = new FakeArchivalStore();
        UUID namespaceId = UUID.randomUUID();
        metadataStore.createNamespace(
                Namespace.builder()
                        .namespaceId(namespaceId)
                        .name("visibility-only")
                        .status(Namespace.NamespaceStatus.REGISTERED)
                        .retentionDays(30)
                        .visibilityArchival(true)
                        .build());
        HistoryEngine engine =
                new HistoryEngine(
                        executionStore,
                        metadataStore,
                        new FakeVisibilityStore(),
                        new FakeMatchingStub(),
                        new ShardMap(256),
                        "node-1",
                        Duration.ofSeconds(20),
                        clock,
                        archivalStore,
                        null,
                        Duration.ofSeconds(5));
        StartWorkflowResult started = start(engine, namespaceId, "wf-vis");
        completeWorkflow(engine, namespaceId, "wf-vis");
        clock.advance(Duration.ofDays(31));
        for (int i = 0; i < 5; i++) {
            engine.processShardTasksOnce();
        }
        io.fuseflow.persistence.spi.model.ArchiveIndexRecord index =
                metadataStore.getArchiveIndex(namespaceId, "wf-vis", started.runId());
        assertNotNull(index);
        assertNull(index.historyUri());
        assertNotNull(index.visibilityUri());
        assertTrue(
                archivalStore.hasVisibility(
                        namespaceId, "visibility-only", "wf-vis", started.runId()));
        assertThrows(
                HistoryException.class,
                () -> engine.getHistory(namespaceId, "wf-vis", started.runId(), 1, 1_000_000));
    }

    @Test
    void noopArchivalStorePostponesDeletionWhenArchivalIsEnabled() {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        FakeExecutionStore executionStore = new FakeExecutionStore();
        FakeMetadataStore metadataStore = new FakeMetadataStore();
        UUID namespaceId = UUID.randomUUID();
        metadataStore.createNamespace(archivalNamespace(namespaceId, "noop-ns"));
        HistoryEngine engine =
                new HistoryEngine(
                        executionStore,
                        metadataStore,
                        new FakeVisibilityStore(),
                        new FakeMatchingStub(),
                        new ShardMap(256),
                        "node-1",
                        Duration.ofSeconds(20),
                        clock,
                        new NoopArchivalStore(),
                        null,
                        Duration.ofSeconds(5));
        StartWorkflowResult started = start(engine, namespaceId, "wf-noop");
        completeWorkflow(engine, namespaceId, "wf-noop");
        int shard = shard(engine, namespaceId, "wf-noop");
        clock.advance(Duration.ofDays(31));
        engine.processShardTasksOnce();
        assertNotNull(executionStore.loadExecution(shard, namespaceId, "wf-noop", started.runId()));
        clock.advance(Duration.ofSeconds(6));
        assertEquals(1, engine.activeAlerts().size());
    }

    @Test
    void openRunIsNeverDeletedByRetention() {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        FakeExecutionStore executionStore = new FakeExecutionStore();
        FakeMetadataStore metadataStore = new FakeMetadataStore();
        UUID namespaceId = UUID.randomUUID();
        metadataStore.registerNamespace(namespaceId, "open-ns");
        HistoryEngine engine =
                new HistoryEngine(
                        executionStore,
                        metadataStore,
                        new FakeVisibilityStore(),
                        new FakeMatchingStub(),
                        new ShardMap(256),
                        "node-1",
                        Duration.ofSeconds(20),
                        clock,
                        new FakeArchivalStore(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5));
        StartWorkflowResult started = start(engine, namespaceId, "wf-open");
        int shard = shard(engine, namespaceId, "wf-open");
        clock.advance(Duration.ofHours(1));
        engine.processShardTasksOnce();
        assertNotNull(executionStore.loadExecution(shard, namespaceId, "wf-open", started.runId()));
        assertFalse(engine.purgeRun(namespaceId, "wf-open", started.runId(), false));
        assertNotNull(executionStore.loadExecution(shard, namespaceId, "wf-open", started.runId()));

        completeWorkflow(engine, namespaceId, "wf-open");
        clock.advance(Duration.ofSeconds(2));
        for (int i = 0; i < 5; i++) {
            engine.processShardTasksOnce();
        }
        assertNull(executionStore.loadExecution(shard, namespaceId, "wf-open", started.runId()));
    }

    private static Namespace archivalNamespace(UUID namespaceId, String name) {
        return Namespace.builder()
                .namespaceId(namespaceId)
                .name(name)
                .status(Namespace.NamespaceStatus.REGISTERED)
                .retentionDays(30)
                .historyArchival(true)
                .visibilityArchival(true)
                .build();
    }

    private static StartWorkflowResult start(
            HistoryEngine engine, UUID namespaceId, String workflowId) {
        return engine.startWorkflow(
                StartWorkflowRequest.builder()
                        .namespaceId(namespaceId)
                        .workflowId(workflowId)
                        .workflowType("TestWorkflow")
                        .taskQueue(QUEUE)
                        .build());
    }

    private static void completeWorkflow(
            HistoryEngine engine, UUID namespaceId, String workflowId) {
        engine.processShardTasksOnce();
        PolledWorkflowTask task =
                engine.pollWorkflowTask(
                                new PollWorkflowTaskRequest(
                                        namespaceId,
                                        QUEUE,
                                        null,
                                        WORKER,
                                        null,
                                        null,
                                        false,
                                        Duration.ZERO))
                        .orElseThrow();
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("result", Map.of("ok", true));
        engine.respondWorkflowTaskCompleted(
                task.taskToken(),
                java.util.List.of(WorkflowCommand.of("CompleteWorkflowExecution", attributes)),
                WORKER);
        engine.processShardTasksOnce();
    }

    private static int shard(HistoryEngine engine, UUID namespaceId, String workflowId) {
        return new ShardMap(256).shardIdFor(namespaceId, workflowId);
    }

    private static final class FakeArchivalStore implements ArchivalStore {
        private final Map<String, byte[]> history = new ConcurrentHashMap<>();
        private final Map<String, String> visibility = new ConcurrentHashMap<>();
        private final Map<String, String> historyUris = new ConcurrentHashMap<>();
        private volatile boolean fail;

        @Override
        public String archiveHistory(
                UUID namespaceId,
                String namespaceName,
                String archivalUri,
                String workflowId,
                UUID runId,
                byte[] historyJsonl) {
            if (fail) {
                throw new ArchivalException("archive store down");
            }
            String key = key(namespaceId, namespaceName, workflowId, runId);
            String uri = "mem://" + key + "/history.jsonl";
            history.put(uri, historyJsonl);
            historyUris.put(key, uri);
            return uri;
        }

        @Override
        public String archiveVisibility(
                UUID namespaceId,
                String namespaceName,
                String archivalUri,
                String workflowId,
                UUID runId,
                VisibilityRecord record) {
            if (fail) {
                throw new ArchivalException("archive store down");
            }
            String key = key(namespaceId, namespaceName, workflowId, runId);
            String uri = "mem://" + key + "/visibility.json";
            visibility.put(uri, record.status().name());
            return uri;
        }

        @Override
        public Optional<byte[]> getArchivedHistory(String objectUri) {
            return Optional.ofNullable(history.get(objectUri));
        }

        boolean hasHistory(
                UUID namespaceId, String namespaceName, String workflowId, UUID runId) {
            return historyUris.containsKey(
                    key(namespaceId, namespaceName, workflowId, runId));
        }

        boolean hasVisibility(
                UUID namespaceId, String namespaceName, String workflowId, UUID runId) {
            return visibility.containsKey(
                    "mem://"
                            + key(namespaceId, namespaceName, workflowId, runId)
                            + "/visibility.json");
        }

        private static String key(
                UUID namespaceId, String namespaceName, String workflowId, UUID runId) {
            return namespaceId + "/" + namespaceName + "/" + workflowId + "/" + runId;
        }
    }
}
