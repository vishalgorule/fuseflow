package io.fuseflow.api.namespace;

import io.fuseflow.api.schedule.ScheduleManager;
import io.fuseflow.api.support.SystemNamespaces;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.Schedule;
import io.fuseflow.persistence.spi.model.VisibilityPage;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityRecord;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Namespace lifecycle operations, including graceful and forced deletion with archive-before-delete
 * cleanup of all execution data.
 */
@Service
public class NamespaceService {

    private static final int PAGE_SIZE = 200;

    private final MetadataStore metadataStore;
    private final VisibilityStore visibilityStore;
    private final TaskStore taskStore;
    private final HistoryEngine engine;
    private final Clock clock;

    public NamespaceService(
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            TaskStore taskStore,
            HistoryEngine engine,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.visibilityStore = visibilityStore;
        this.taskStore = taskStore;
        this.engine = engine;
        this.clock = clock;
    }

    public void delete(String namespaceName, boolean force) {
        if (SystemNamespaces.SYSTEM_NAMESPACE.equals(namespaceName)) {
            throw new HistoryException(
                    Code.PERMISSION_DENIED,
                    "The fuseflow-system namespace cannot be deleted");
        }
        Namespace namespace = metadataStore.getNamespaceByName(namespaceName);
        if (namespace == null) {
            throw new HistoryException(Code.NOT_FOUND, "Namespace not found: " + namespaceName);
        }
        if (namespace.status() == Namespace.NamespaceStatus.DELETING && !force) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION,
                    "Namespace is being deleted; retry with force=true");
        }
        UUID namespaceId = namespace.namespaceId();
        if (!force) {
            long running =
                    visibilityStore.count(
                            namespaceId,
                            VisibilityQuery.builder().status(WorkflowStatus.RUNNING).build());
            if (running > 0) {
                throw new HistoryException(
                        Code.FAILED_PRECONDITION,
                        "Namespace has open executions; terminate them or use force=true");
            }
            if (metadataStore.countSchedules(namespaceId) > 0) {
                throw new HistoryException(
                        Code.FAILED_PRECONDITION,
                        "Namespace has schedules; delete them or use force=true");
            }
        } else if (namespace.status() != Namespace.NamespaceStatus.DELETING) {
            Namespace deleting =
                    copyBuilder(namespace, Namespace.NamespaceStatus.DELETING, clock.instant())
                            .build();
            metadataStore.updateNamespace(deleting, namespace.version());
        }

        Namespace system = SystemNamespaces.ensure(metadataStore, clock);
        for (Schedule schedule : metadataStore.listSchedules(namespaceId)) {
            try {
                engine.terminateWorkflow(
                        system.namespaceId(),
                        ScheduleManager.scheduleWorkflowId(schedule.scheduleId()),
                        null,
                        "Namespace deleted: " + namespaceName,
                        null,
                        "fuseflow-api");
            } catch (HistoryException e) {
                if (e.code() != Code.NOT_FOUND && e.code() != Code.FAILED_PRECONDITION) {
                    throw e;
                }
            }
        }

        List<VisibilityRecord> runs = listAllRuns(namespaceId);
        for (VisibilityRecord run : runs) {
            if (run.status() == WorkflowStatus.RUNNING) {
                try {
                    engine.terminateWorkflow(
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
            try {
                engine.purgeRun(namespaceId, run.workflowId(), run.runId(), true);
            } catch (HistoryException e) {
                throw e;
            } catch (RuntimeException e) {
                throw new HistoryException(
                        Code.UNAVAILABLE,
                        "Namespace cleanup failed, retry: " + e.getMessage());
            }
        }
        taskStore.deleteNamespace(namespaceId);
        visibilityStore.deleteNamespace(namespaceId);
        metadataStore.deleteNamespace(namespaceId);
    }

    private List<VisibilityRecord> listAllRuns(UUID namespaceId) {
        List<VisibilityRecord> runs = new ArrayList<>();
        String token = null;
        while (true) {
            VisibilityPage page =
                    visibilityStore.list(
                            namespaceId,
                            VisibilityQuery.all(),
                            OrderBy.START_TIME_ASC,
                            token,
                            PAGE_SIZE);
            runs.addAll(page.items());
            token = page.nextPageToken();
            if (token == null || token.isBlank()) {
                break;
            }
        }
        return runs;
    }

    private static Namespace.Builder copyBuilder(
            Namespace existing, Namespace.NamespaceStatus status, Instant updatedAt) {
        return Namespace.builder()
                .namespaceId(existing.namespaceId())
                .name(existing.name())
                .status(status)
                .description(existing.description())
                .ownerEmail(existing.ownerEmail())
                .retentionDays(existing.retentionDays())
                .apiRateLimitRps(existing.apiRateLimitRps())
                .taskQueueRateLimitOps(existing.taskQueueRateLimitOps())
                .historyArchival(existing.historyArchival())
                .visibilityArchival(existing.visibilityArchival())
                .archivalUri(existing.archivalUri())
                .replicationConfigJson(existing.replicationConfigJson())
                .version(existing.version())
                .createdAt(existing.createdAt())
                .updatedAt(updatedAt);
    }
}
