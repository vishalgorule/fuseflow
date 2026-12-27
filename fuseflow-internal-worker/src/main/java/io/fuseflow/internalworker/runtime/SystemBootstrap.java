package io.fuseflow.internalworker.runtime;

import io.fuseflow.api.v1.StartWorkflowExecutionResponse;

import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Ensures the fuseflow-system namespace exists through the API and starts the rebalance
 * coordinator workflow. The worker has no database connection.
 */
public final class SystemBootstrap implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SystemBootstrap.class);

    private static final String REBALANCE_WORKFLOW_ID = "system/rebalance-coordinator";
    private static final String REBALANCE_WORKFLOW_TYPE = "RebalanceCoordinatorWorkflow";

    private final InternalWorkerClient client;
    private final String identity;
    private final long rebalanceIntervalMs;
    private final long heartbeatTtlMs;
    private final int maxShardReleases;
    private final int maxPartitionReleases;

    public SystemBootstrap(
            InternalWorkerClient client,
            String identity,
            long rebalanceIntervalMs,
            long heartbeatTtlMs,
            int maxShardReleases,
            int maxPartitionReleases) {
        this.client = client;
        this.identity = identity;
        this.rebalanceIntervalMs = rebalanceIntervalMs;
        this.heartbeatTtlMs = heartbeatTtlMs;
        this.maxShardReleases = maxShardReleases;
        this.maxPartitionReleases = maxPartitionReleases;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!ensureSystemNamespace()) {
            return;
        }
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
                if (InternalWorkerClient.isTransient(e)
                        || InternalWorkerClient.isNotFound(e)) {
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

    private boolean ensureSystemNamespace() {
        for (int attempt = 0; attempt < 30; attempt++) {
            try {
                client.ensureSystemNamespace();
                return true;
            } catch (StatusRuntimeException e) {
                if (InternalWorkerClient.isTransient(e)
                        || InternalWorkerClient.isNotFound(e)) {
                    sleep(200);
                    continue;
                }
                log.warn("Failed to ensure system namespace: {}", e.getStatus());
                return false;
            } catch (RuntimeException e) {
                log.warn("Failed to ensure system namespace", e);
                return false;
            }
        }
        log.warn("System namespace could not be ensured; API service was not reachable");
        return false;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
