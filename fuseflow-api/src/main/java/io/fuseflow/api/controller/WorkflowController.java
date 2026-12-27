package io.fuseflow.api.controller;

import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.api.support.SystemNamespaces;
import io.fuseflow.api.support.RequestParsing;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.json.Json;
import io.fuseflow.history.model.QueryWorkflowResult;
import io.fuseflow.history.model.SignalWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowRequest;
import io.fuseflow.history.model.StartWorkflowResult;
import io.fuseflow.history.model.UpdateWorkflowRequest;
import io.fuseflow.history.model.UpdateWorkflowResult;
import io.fuseflow.history.visibility.VisibilityQueryParser;
import io.fuseflow.history.model.WorkflowDescription;
import io.fuseflow.history.model.WorkflowHistory;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.HistoryEvent;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.OrderBy;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.VisibilityPage;
import io.fuseflow.persistence.spi.model.VisibilityQuery;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Workflow REST API: start, describe, history, terminate, list, and count.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/executions")
public class WorkflowController {

    private final MetadataStore metadataStore;
    private final VisibilityStore visibilityStore;
    private final HistoryEngine engine;
    private final NamespaceLookup namespaceLookup;

    public WorkflowController(
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            HistoryEngine engine,
            NamespaceLookup namespaceLookup) {
        this.metadataStore = metadataStore;
        this.visibilityStore = visibilityStore;
        this.engine = engine;
        this.namespaceLookup = namespaceLookup;
    }

    @PostMapping
    public Map<String, Object> start(
            @PathVariable String ns, @RequestBody StartWorkflowBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Start request body is required");
        }
        SystemNamespaces.requireStartAllowed(namespace, body.identity());
        StartWorkflowResult result = engine.startWorkflow(startRequest(namespace, body));
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("namespace", namespace.name());
        response.put("workflowId", result.workflowId());
        response.put("runId", result.runId());
        response.put("started", result.started());
        return response;
    }

    @GetMapping("/count")
    public Map<String, Object> count(
            @PathVariable String ns, @RequestParam(required = false) String query) {
        Namespace namespace = namespaceLookup.require(ns);
        VisibilityQuery parsed = VisibilityQueryParser.parse(query, attributeTypes());
        return Map.of("count", visibilityStore.count(namespace.namespaceId(), parsed));
    }

    @GetMapping
    public Map<String, Object> list(
            @PathVariable String ns,
            @RequestParam(required = false) String query,
            @RequestParam(required = false, defaultValue = "20") int pageSize,
            @RequestParam(required = false) String nextPageToken,
            @RequestParam(required = false) String orderBy) {
        Namespace namespace = namespaceLookup.require(ns);
        if (pageSize < 1 || pageSize > 1_000) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "pageSize must be in range 1..1000");
        }
        VisibilityQuery parsed = VisibilityQueryParser.parse(query, attributeTypes());
        OrderBy order = RequestParsing.parseOrderBy(orderBy);
        VisibilityPage page =
                visibilityStore.list(namespace.namespaceId(), parsed, order, nextPageToken, pageSize);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("executions", page.items());
        response.put("nextPageToken", page.nextPageToken());
        return response;
    }

    @GetMapping("/{workflowId}")
    public WorkflowDescription describe(
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestParam(required = false) String runId) {
        Namespace namespace = namespaceLookup.require(ns);
        return engine.describeWorkflow(
                namespace.namespaceId(), workflowId, RequestParsing.parseUuidOrNull(runId));
    }

    @GetMapping("/{workflowId}/history")
    public Map<String, Object> history(
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestParam(required = false) String runId,
            @RequestParam(required = false) String nextPageToken,
            @RequestParam(required = false) Long fromEventId,
            @RequestParam(required = false) Integer maxBytes) {
        Namespace namespace = namespaceLookup.require(ns);
        long from = fromEventId == null ? parseNextPageToken(nextPageToken) : fromEventId;
        WorkflowHistory history =
                engine.getHistory(
                        namespace.namespaceId(),
                        workflowId,
                        RequestParsing.parseUuidOrNull(runId),
                        from,
                        maxBytes == null ? 0 : maxBytes);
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
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestBody(required = false) TerminateWorkflowBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        engine.terminateWorkflow(
                namespace.namespaceId(),
                workflowId,
                body == null ? null : RequestParsing.parseUuidOrNull(body.runId()),
                body == null ? null : body.reason(),
                body == null ? null : body.details(),
                body == null ? null : body.identity());
        return Map.of();
    }

    @PostMapping("/{workflowId}/signal")
    public Map<String, Object> signal(
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestBody SignalBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Signal request body is required");
        }
        engine.signalWorkflow(
                new SignalWorkflowRequest(
                        namespace.namespaceId(),
                        workflowId,
                        RequestParsing.parseUuidOrNull(body.runId()),
                        body.signalName(),
                        body.input(),
                        body.requestId(),
                        body.identity()));
        return Map.of();
    }

    @PostMapping("/{workflowId}/signal-with-start")
    public Map<String, Object> signalWithStart(
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestBody SignalWithStartBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Signal-with-start request body is required");
        }
        SystemNamespaces.requireStartAllowed(namespace, body.identity());
        StartWorkflowRequest start =
                StartWorkflowRequest.builder()
                        .namespaceId(namespace.namespaceId())
                        .workflowId(workflowId)
                        .workflowType(body.workflowType())
                        .taskQueue(body.taskQueue())
                        .input(body.input())
                        .workflowExecutionTimeoutMs(
                                body.workflowExecutionTimeoutMs() == null
                                        ? 0
                                        : body.workflowExecutionTimeoutMs())
                        .workflowRunTimeoutMs(
                                body.workflowRunTimeoutMs() == null
                                        ? 0
                                        : body.workflowRunTimeoutMs())
                        .workflowTaskTimeoutMs(
                                body.workflowTaskTimeoutMs() == null
                                        ? 10_000
                                        : body.workflowTaskTimeoutMs())
                        .requestId(body.requestId())
                        .memo(body.memo())
                        .searchAttributes(body.searchAttributes())
                        .reusePolicy(RequestParsing.parseReusePolicy(body.workflowIdReusePolicy()))
                        .conflictPolicy(
                                RequestParsing.parseConflictPolicy(body.workflowIdConflictPolicy()))
                        .identity(body.identity())
                        .buildId(body.buildId())
                        .build();
        StartWorkflowResult result =
                engine.signalWithStart(start, body.signalName(), body.signalInput());
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("namespace", namespace.name());
        response.put("workflowId", result.workflowId());
        response.put("runId", result.runId());
        response.put("started", result.started());
        return response;
    }

    @PostMapping("/{workflowId}/cancel")
    public Map<String, Object> cancel(
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestBody(required = false) CancelWorkflowBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        String cause = null;
        if (body != null) {
            cause = body.cause() != null ? body.cause() : body.reason();
        }
        engine.requestCancelWorkflow(
                namespace.namespaceId(),
                workflowId,
                body == null ? null : RequestParsing.parseUuidOrNull(body.runId()),
                cause,
                body == null ? null : body.identity());
        return Map.of();
    }

    @PostMapping("/{workflowId}/query")
    public Map<String, Object> query(
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestBody QueryBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Query request body is required");
        }
        QueryWorkflowResult result =
                engine.queryWorkflow(
                        namespace.namespaceId(),
                        workflowId,
                        RequestParsing.parseUuidOrNull(body.runId()),
                        body.queryType(),
                        body.args(),
                        body.consistency(),
                        body.queryRejectCondition(),
                        body.timeoutMs() == null
                                ? java.time.Duration.ofSeconds(10)
                                : java.time.Duration.ofMillis(body.timeoutMs()));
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
            @PathVariable String ns,
            @PathVariable String workflowId,
            @RequestBody UpdateBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Update request body is required");
        }
        String updateName = body.updateName() != null ? body.updateName() : body.updateType();
        UpdateWorkflowResult result =
                engine.updateWorkflow(
                        new UpdateWorkflowRequest(
                                namespace.namespaceId(),
                                workflowId,
                                RequestParsing.parseUuidOrNull(body.runId()),
                                body.updateId(),
                                updateName,
                                body.input(),
                                body.waitForStage(),
                                body.timeoutMs() == null
                                        ? java.time.Duration.ofSeconds(10)
                                        : java.time.Duration.ofMillis(body.timeoutMs())));
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("updateId", result.updateId());
        response.put("stage", result.stage());
        response.put("result", result.result());
        if (result.failure() != null) {
            response.put("failure", result.failure());
        }
        return response;
    }

    private static StartWorkflowRequest startRequest(Namespace namespace, StartWorkflowBody body) {
        return StartWorkflowRequest.builder()
                .namespaceId(namespace.namespaceId())
                .workflowId(body.workflowId())
                .workflowType(body.workflowType())
                .taskQueue(body.taskQueue())
                .input(body.input())
                .workflowExecutionTimeoutMs(
                        body.workflowExecutionTimeoutMs() == null ? 0 : body.workflowExecutionTimeoutMs())
                .workflowRunTimeoutMs(
                        body.workflowRunTimeoutMs() == null ? 0 : body.workflowRunTimeoutMs())
                .workflowTaskTimeoutMs(
                        body.workflowTaskTimeoutMs() == null ? 10_000 : body.workflowTaskTimeoutMs())
                .requestId(body.requestId())
                .memo(body.memo())
                .searchAttributes(body.searchAttributes())
                .reusePolicy(RequestParsing.parseReusePolicy(body.workflowIdReusePolicy()))
                .conflictPolicy(RequestParsing.parseConflictPolicy(body.workflowIdConflictPolicy()))
                .identity(body.identity())
                .buildId(body.buildId())
                .build();
    }

    private static long parseNextPageToken(String nextPageToken) {
        if (nextPageToken == null || nextPageToken.isBlank()) {
            return 0;
        }
        try {
            return Long.parseLong(nextPageToken);
        } catch (NumberFormatException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid nextPageToken");
        }
    }

    private Map<String, SearchAttributeType> attributeTypes() {
        Map<String, SearchAttributeType> types = new HashMap<>();
        for (SearchAttribute attribute : metadataStore.listSearchAttributes()) {
            types.put(attribute.name(), attribute.type());
        }
        return types;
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
