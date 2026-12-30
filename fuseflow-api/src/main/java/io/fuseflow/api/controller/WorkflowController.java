package io.fuseflow.api.controller;

import io.fuseflow.api.commands.WorkflowCommands;
import io.fuseflow.api.service.WorkflowService;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.model.QueryWorkflowResult;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.UpdateWorkflowResult;
import io.fuseflow.contracts.model.WorkflowDescription;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.contracts.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.VisibilityPage;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Workflow REST API: start, describe, history, terminate, list, and count.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/executions")
public class WorkflowController {

    private final WorkflowService workflowService;

    public WorkflowController(WorkflowService workflowService) {
        this.workflowService = workflowService;
    }

    @PostMapping
    public Map<String, Object> start(
            @PathVariable("ns") String ns, @RequestBody StartWorkflowBody body) {
        StartWorkflowResult result =
                workflowService.start(
                        ns,
                        body == null
                                ? null
                                : new WorkflowCommands.Start(
                                        body.workflowId(),
                                        body.workflowType(),
                                        body.taskQueue(),
                                        body.input(),
                                        body.workflowExecutionTimeoutMs(),
                                        body.workflowRunTimeoutMs(),
                                        body.workflowTaskTimeoutMs(),
                                        body.workflowIdReusePolicy(),
                                        body.workflowIdConflictPolicy(),
                                        body.requestId(),
                                        body.memo(),
                                        body.searchAttributes(),
                                        body.identity(),
                                        body.buildId()));
        return startResponse(ns, result);
    }

    @GetMapping("/count")
    public Map<String, Object> count(
            @PathVariable("ns") String ns, @RequestParam(value = "query", required = false) String query) {
        return Map.of("count", workflowService.count(ns, query));
    }

    @GetMapping
    public Map<String, Object> list(
            @PathVariable("ns") String ns,
            @RequestParam(value = "query", required = false) String query,
            @RequestParam(value = "pageSize", required = false, defaultValue = "20") int pageSize,
            @RequestParam(value = "nextPageToken", required = false) String nextPageToken,
            @RequestParam(value = "orderBy", required = false) String orderBy) {
        VisibilityPage page =
                workflowService.list(ns, query, pageSize, nextPageToken, orderBy);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("executions", page.items());
        response.put("nextPageToken", page.nextPageToken());
        return response;
    }

    @GetMapping("/{workflowId}")
    public WorkflowDescription describe(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestParam(value = "runId", required = false) String runId) {
        return workflowService.describe(ns, workflowId, runId);
    }

    @GetMapping("/{workflowId}/history")
    public Map<String, Object> history(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestParam(value = "runId", required = false) String runId,
            @RequestParam(value = "nextPageToken", required = false) String nextPageToken,
            @RequestParam(value = "fromEventId", required = false) Long fromEventId,
            @RequestParam(value = "maxBytes", required = false) Integer maxBytes,
            @RequestParam(
                    value = "waitForNewEvent", required = false, defaultValue = "false")
                    boolean waitForNewEvent) {
        WorkflowHistory history =
                workflowService.history(
                        ns,
                        workflowId,
                        runId,
                        nextPageToken,
                        fromEventId,
                        maxBytes,
                        waitForNewEvent);
        List<Map<String, Object>> events = new ArrayList<>();
        for (HistoryEvent event : history.events()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("eventId", event.eventId());
            item.put("eventTime", event.eventTime());
            item.put("eventType", event.eventType());
            item.put("data", Json.readValue(event.dataJson()));
            events.add(item);
        }
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("events", events);
        response.put("nextPageToken", history.nextPageToken());
        response.put("archived", history.archived());
        return response;
    }

    @PostMapping("/{workflowId}/terminate")
    public Map<String, Object> terminate(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestBody(required = false) TerminateWorkflowBody body) {
        workflowService.terminate(
                ns,
                workflowId,
                body == null
                        ? null
                        : new WorkflowCommands.Terminate(
                                body.runId(), body.reason(), body.details(), body.identity()));
        return Map.of();
    }

    @DeleteMapping("/{workflowId}")
    public ResponseEntity<Void> delete(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestParam(value = "runId", required = false) String runId) {
        workflowService.delete(ns, workflowId, runId);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{workflowId}/signal")
    public Map<String, Object> signal(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestBody SignalBody body) {
        workflowService.signal(
                ns,
                workflowId,
                body == null
                        ? null
                        : new WorkflowCommands.Signal(
                                body.runId(),
                                body.signalName(),
                                body.input(),
                                body.requestId(),
                                body.identity()));
        return Map.of();
    }

    @PostMapping("/{workflowId}/signal-with-start")
    public Map<String, Object> signalWithStart(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestBody SignalWithStartBody body) {
        StartWorkflowResult result =
                workflowService.signalWithStart(
                        ns,
                        workflowId,
                        body == null
                                ? null
                                : new WorkflowCommands.SignalWithStart(
                                        body.workflowType(),
                                        body.taskQueue(),
                                        body.input(),
                                        body.workflowExecutionTimeoutMs(),
                                        body.workflowRunTimeoutMs(),
                                        body.workflowTaskTimeoutMs(),
                                        body.workflowIdReusePolicy(),
                                        body.workflowIdConflictPolicy(),
                                        body.requestId(),
                                        body.memo(),
                                        body.searchAttributes(),
                                        body.identity(),
                                        body.buildId(),
                                        body.signalName(),
                                        body.signalInput()));
        return startResponse(ns, result);
    }

    @PostMapping("/{workflowId}/cancel")
    public Map<String, Object> cancel(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestBody(required = false) CancelWorkflowBody body) {
        workflowService.cancel(
                ns,
                workflowId,
                body == null
                        ? null
                        : new WorkflowCommands.Cancel(
                                body.runId(),
                                body.cause(),
                                body.reason(),
                                body.identity()));
        return Map.of();
    }

    @PostMapping("/{workflowId}/query")
    public Map<String, Object> query(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestBody QueryBody body) {
        QueryWorkflowResult result =
                workflowService.query(
                        ns,
                        workflowId,
                        body == null
                                ? null
                                : new WorkflowCommands.Query(
                                        body.runId(),
                                        body.queryType(),
                                        body.args(),
                                        body.consistency(),
                                        body.queryRejectCondition(),
                                        body.timeoutMs()));
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("queryType", body.queryType());
        response.put("result", result.result());
        if (result.failure() != null) {
            response.put("failure", result.failure());
        }
        return response;
    }

    @PostMapping("/{workflowId}/updates")
    public Map<String, Object> update(
            @PathVariable("ns") String ns,
            @PathVariable("workflowId") String workflowId,
            @RequestBody UpdateBody body) {
        UpdateWorkflowResult result =
                workflowService.update(
                        ns,
                        workflowId,
                        body == null
                                ? null
                                : new WorkflowCommands.Update(
                                        body.runId(),
                                        body.updateId(),
                                        body.updateName(),
                                        body.updateType(),
                                        body.input(),
                                        body.waitForStage(),
                                        body.timeoutMs()));
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("updateId", result.updateId());
        response.put("stage", result.stage());
        response.put("result", result.result());
        if (result.failure() != null) {
            response.put("failure", result.failure());
        }
        return response;
    }

    private static Map<String, Object> startResponse(
            String namespaceName, StartWorkflowResult result) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("namespace", namespaceName);
        response.put("workflowId", result.workflowId());
        response.put("runId", result.runId());
        response.put("started", result.started());
        return response;
    }

    public record StartWorkflowBody(
            String workflowId,
            String workflowType,
            String taskQueue,
            Object input,
            Long workflowExecutionTimeoutMs,
            Long workflowRunTimeoutMs,
            Long workflowTaskTimeoutMs,
            String workflowIdReusePolicy,
            String workflowIdConflictPolicy,
            String requestId,
            Map<String, Object> memo,
            Map<String, Object> searchAttributes,
            String identity,
            String buildId) {
    }

    public record TerminateWorkflowBody(
            String runId, String reason, Object details, String identity) {
    }

    public record SignalBody(
            String signalName,
            Object input,
            String requestId,
            String identity,
            String runId) {
    }

    public record SignalWithStartBody(
            String workflowType,
            String taskQueue,
            Object input,
            Long workflowExecutionTimeoutMs,
            Long workflowRunTimeoutMs,
            Long workflowTaskTimeoutMs,
            String workflowIdReusePolicy,
            String workflowIdConflictPolicy,
            String requestId,
            Map<String, Object> memo,
            Map<String, Object> searchAttributes,
            String identity,
            String buildId,
            String signalName,
            Object signalInput) {
    }

    public record CancelWorkflowBody(
            String runId, String cause, String reason, String identity) {
    }

    public record QueryBody(
            String queryType,
            Object args,
            String consistency,
            String queryRejectCondition,
            String runId,
            Long timeoutMs) {
    }

    public record UpdateBody(
            String updateId,
            String updateName,
            String updateType,
            Object input,
            String waitForStage,
            String runId,
            Long timeoutMs) {
    }
}
