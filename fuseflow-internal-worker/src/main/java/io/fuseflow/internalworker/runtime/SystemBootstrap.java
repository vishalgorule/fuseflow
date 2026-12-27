package io.fuseflow.internalworker.runtime;

import io.fuseflow.api.v1.StartWorkflowExecutionResponse;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;

import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Ensures the fuseflow-system namespace exists and starts the rebalance coordinator workflow.
 */
public final class SystemBootstrap implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SystemBootstrap.class);

    private static final String REBALANCE_WORKFLOW_ID = "system/rebalance-coordinator";
    private static final String REBALANCE_WORKFLOW_TYPE = "RebalanceCoordinatorWorkflow";

    private final MetadataStore metadataStore;
    private final InternalWorkerClient client;
    private final Clock clock;
    private final String identity;
    private final long rebalanceIntervalMs;
    private final long heartbeatTtlMs;
    private final int maxShardReleases;
    private final int maxPartitionReleases;

    public SystemBootstrap(
            MetadataStore metadataStore,
            InternalWorkerClient client,
            Clock clock,
            String identity,
            long rebalanceIntervalMs,
            long heartbeatTtlMs,
            int maxShardReleases,
            int maxPartitionReleases) {
        this.metadataStore = metadataStore;
        this.client = client;
        this.clock = clock;
        this.identity = identity;
        this.rebalanceIntervalMs = rebalanceIntervalMs;
        this.heartbeatTtlMs = heartbeatTtlMs;
        this.maxShardReleases = maxShardReleases;
        this.maxPartitionReleases = maxPartitionReleases;
    }

    @Override
    public void run(ApplicationArguments args) {
        ensureSystemNamespace();
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("intervalMs", rebalanceIntervalMs);
        input.put("heartbeatTtlMs", heartbeatTtlMs);
        input.put("maxShardReleases", maxShardReleases);
        input.put("maxPartitionReleases", maxPartitionReleases);
        for (int attempt = 0; attempt < 30; attempt++) {
            try {
                StartWorkflowExecutionResponse response =
                        client.startWorkflow(
                                "fuseflow-system",
                                REBALANCE_WORKFLOW_ID,
                                REBALANCE_WORKFLOW_TYPE,
                                "fuseflow-system",
                                input,
                                null,
                                identity,
                                "ALLOW_DUPLICATE",
                                "USE_EXISTING",
                                0,
                                0,
                                10_000);
                log.info(
                        "Rebalance coordinator ready: workflowId={} runId={} started={}",
                        REBALANCE_WORKFLOW_ID,
                        response.getRunId(),
                        response.getStarted());
                return;
            } catch (StatusRuntimeException e) {
                if (InternalWorkerClient.isTransient(e) || InternalWorkerClient.isNotFound(e)) {
                    sleep(200);
                    continue;
                }
                log.warn("Failed to start rebalance coordinator: {}", e.getStatus());
                return;
            } catch (RuntimeException e) {
                log.warn("Failed to start rebalance coordinator", e);
                return;
            }
        }
        log.warn("Rebalance coordinator could not be started; API service was not reachable");
    }

    private void ensureSystemNamespace() {
        Namespace existing = metadataStore.getNamespaceByName("fuseflow-system");
        if (existing != null) {
            return;
        }
        Instant now = clock.instant();
        Namespace namespace =
                Namespace.builder()
                        .namespaceId(UUID.randomUUID())
                        .name("fuseflow-system")
                        .status(Namespace.NamespaceStatus.REGISTERED)
                        .description("FuseFlow system workflows")
                        .retentionDays(30)
                        .version(0)
                        .createdAt(now)
                        .updatedAt(now)
                        .build();
        try {
            metadataStore.createNamespace(namespace);
        } catch (RuntimeException e) {
            if (metadataStore.getNamespaceByName("fuseflow-system") == null) {
                throw e;
            }
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
