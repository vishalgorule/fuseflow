package io.fuseflow.api.controller;

import io.fuseflow.api.service.TaskQueueService;
import io.fuseflow.contracts.model.TaskQueueDescription;
import io.fuseflow.contracts.model.WorkerVersioningRules;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Task queue REST API. Queues are created lazily on first use.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/task-queues")
public class TaskQueueController {

    private final TaskQueueService taskQueueService;

    public TaskQueueController(TaskQueueService taskQueueService) {
        this.taskQueueService = taskQueueService;
    }

    @GetMapping
    public List<TaskQueueMetadata> list(@PathVariable("ns") String ns) {
        return taskQueueService.list(ns);
    }

    @GetMapping("/{queue}")
    public TaskQueueDescription describe(@PathVariable("ns") String ns, @PathVariable("queue") String queue) {
        return taskQueueService.describe(ns, queue);
    }

    @PutMapping("/{queue}/rate-limit")
    public TaskQueueMetadata updateRateLimit(
            @PathVariable("ns") String ns,
            @PathVariable("queue") String queue,
            @RequestBody Map<String, Object> body) {
        return taskQueueService.updateRateLimit(ns, queue, body);
    }

    @GetMapping("/{queue}/versioning-rules")
    public Map<String, Object> getVersioningRules(
            @PathVariable("ns") String ns, @PathVariable("queue") String queue) {
        TaskQueueMetadata metadata = taskQueueService.getVersioningRules(ns, queue);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("versioning", rulesMap(metadata.versioningJson()));
        return response;
    }

    @PutMapping("/{queue}/versioning-rules")
    public Map<String, Object> updateVersioningRules(
            @PathVariable("ns") String ns,
            @PathVariable("queue") String queue,
            @RequestBody Map<String, Object> body) {
        TaskQueueMetadata metadata = taskQueueService.updateVersioningRules(ns, queue, body);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("versioning", rulesMap(metadata.versioningJson()));
        return response;
    }

    private static Map<String, Object> rulesMap(String json) {
        if (json == null || json.isBlank()) {
            return WorkerVersioningRules.none().toMap();
        }
        return WorkerVersioningRules.parse(json).toMap();
    }
}
