package io.fuseflow.api.controller;

import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.TaskQueueDescription;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Task queue REST API. Queues are created lazily on first use.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/task-queues")
public class TaskQueueController {

    private final MetadataStore metadataStore;
    private final HistoryEngine engine;
    private final NamespaceLookup namespaceLookup;
    private final Clock clock;

    public TaskQueueController(
            MetadataStore metadataStore,
            HistoryEngine engine,
            NamespaceLookup namespaceLookup,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.engine = engine;
        this.namespaceLookup = namespaceLookup;
        this.clock = clock;
    }

    @GetMapping
    public List<TaskQueueMetadata> list(@PathVariable String ns) {
        Namespace namespace = namespaceLookup.require(ns);
        return metadataStore.listTaskQueues(namespace.namespaceId());
    }

    @GetMapping("/{queue}")
    public TaskQueueDescription describe(@PathVariable String ns, @PathVariable String queue) {
        Namespace namespace = namespaceLookup.require(ns);
        return engine.describeTaskQueue(namespace.namespaceId(), queue);
    }

    @PutMapping("/{queue}/rate-limit")
    public TaskQueueMetadata updateRateLimit(
            @PathVariable String ns,
            @PathVariable String queue,
            @RequestBody Map<String, Object> body) {
        Namespace namespace = namespaceLookup.require(ns);
        Instant now = clock.instant();
        TaskQueueMetadata existing =
                metadataStore.getOrCreateTaskQueue(namespace.namespaceId(), queue, now);
        Integer rateLimit = null;
        if (body != null && body.get("rateLimitOpsPerSec") != null) {
            rateLimit = Json.intValue(body, "rateLimitOpsPerSec", 0);
            if (rateLimit < 0) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "rateLimitOpsPerSec must not be negative");
            }
        }
        return metadataStore.upsertTaskQueue(
                copyQueue(existing, now, rateLimit, existing.versioningJson()));
    }

    @GetMapping("/{queue}/versioning-rules")
    public Map<String, Object> getVersioningRules(
            @PathVariable String ns, @PathVariable String queue) {
        Namespace namespace = namespaceLookup.require(ns);
        TaskQueueMetadata metadata = requireQueue(namespace, queue);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("versioning", Json.readValue(metadata.versioningJson()));
        return response;
    }

    @PutMapping("/{queue}/versioning-rules")
    public TaskQueueMetadata updateVersioningRules(
            @PathVariable String ns,
            @PathVariable String queue,
            @RequestBody Map<String, Object> body) {
        Namespace namespace = namespaceLookup.require(ns);
        Instant now = clock.instant();
        TaskQueueMetadata existing =
                metadataStore.getOrCreateTaskQueue(namespace.namespaceId(), queue, now);
        String versioningJson = body == null ? existing.versioningJson() : Json.write(body);
        return metadataStore.upsertTaskQueue(
                copyQueue(existing, now, null, versioningJson));
    }

    private TaskQueueMetadata requireQueue(Namespace namespace, String queue) {
        TaskQueueMetadata metadata = metadataStore.getTaskQueue(namespace.namespaceId(), queue);
        if (metadata == null) {
            throw new HistoryException(Code.NOT_FOUND, "Task queue not found: " + queue);
        }
        return metadata;
    }

    private static TaskQueueMetadata copyQueue(
            TaskQueueMetadata existing, Instant now, Integer rateLimit, String versioningJson) {
        return TaskQueueMetadata.builder()
                .namespaceId(existing.namespaceId())
                .name(existing.name())
                .partitionCount(existing.partitionCount())
                .rateLimitOpsPerSec(
                        rateLimit == null ? existing.rateLimitOpsPerSec() : rateLimit)
                .versioningJson(versioningJson)
                .createdAt(existing.createdAt())
                .lastUsedAt(now)
                .build();
    }
}
