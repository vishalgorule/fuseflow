package io.fuseflow.history.engine;

import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.persistence.spi.ShardMap;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

final class EngineHarness {

    final UUID namespaceId = UUID.randomUUID();
    final Instant startTime = Instant.parse("2026-01-01T00:00:00Z");
    final MutableClock clock = new MutableClock(startTime);
    final FakeExecutionStore executionStore = new FakeExecutionStore();
    final FakeMetadataStore metadataStore = new FakeMetadataStore();
    final FakeMatchingStub matching = new FakeMatchingStub();
    final ShardMap shardMap = new ShardMap(256, 256);
    final HistoryEngine engine;

    EngineHarness() {
        metadataStore.registerNamespace(namespaceId, "test-ns");
        engine =
                new HistoryEngine(
                        executionStore,
                        metadataStore,
                        new FakeVisibilityStore(),
                        matching,
                        shardMap,
                        "test-node",
                        Duration.ofSeconds(20),
                        clock);
    }

    StartWorkflowResult start(String workflowId, String taskQueue) {
        return engine.startWorkflow(
                StartWorkflowRequest.builder()
                        .namespaceId(namespaceId)
                        .workflowId(workflowId)
                        .workflowType("TestWorkflow")
                        .taskQueue(taskQueue)
                        .build());
    }

    StartWorkflowResult start(StartWorkflowRequest request) {
        return engine.startWorkflow(request);
    }

    void processShardTasks() {
        engine.processShardTasksOnce();
    }

    int shardIdFor(String workflowId) {
        return shardMap.shardIdFor(namespaceId, workflowId);
    }
}
