package io.fuseflow.internalworker.schedule;

import io.fuseflow.api.v1.DescribeWorkflowExecutionResponse;
import io.fuseflow.api.v1.StartWorkflowExecutionResponse;
import io.fuseflow.internalworker.runtime.InternalWorkerClient;

import io.grpc.StatusRuntimeException;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Fires one schedule: overlap policy handling, idempotent target start, and run record.
 */
public final class ScheduleFireActivityImpl implements ScheduleFireActivity {

    private static final String REUSE_ALLOW_DUPLICATE = "ALLOW_DUPLICATE";
    private static final String CONFLICT_FAIL = "FAIL";
    private static final String CONFLICT_TERMINATE = "TERMINATE_EXISTING";

    private final InternalWorkerClient client;
    private final Clock clock;
    private final String identity;

    public ScheduleFireActivityImpl(
            InternalWorkerClient client, Clock clock, String identity) {
        this.client = client;
        this.clock = clock;
        this.identity = identity;
    }

    @Override
    public Map<String, Object> fire(Map<String, Object> input) {
        Map<String, Object> safe = input == null ? Map.of() : input;
        String scheduleId = string(safe.get("scheduleId"));
        String scheduleNamespaceId = string(safe.get("scheduleNamespaceId"));
        String overlapPolicy = string(safe.get("overlapPolicy"));
        String fireKey = string(safe.get("fireKey"));
        long fireTimeMs = longValue(safe.get("fireTimeMs"), clock.millis());
        Map<String, Object> action = asMap(safe.get("action"));
        String targetNamespace = string(action.get("namespace"));
        if (scheduleId == null || scheduleNamespaceId == null || fireKey == null) {
            throw new IllegalArgumentException("Schedule fire request is incomplete");
        }
        UUID scheduleNamespaceUuid = UUID.fromString(scheduleNamespaceId);
        Map<String, Object> existing =
                client.getScheduleRun(scheduleNamespaceUuid, scheduleId, fireKey);
        if (existing != null) {
            String existingOutcome = string(existing.get("outcome"));
            Map<String, Object> result =
                    baseResult(fireTimeMs, fireKey, existingOutcome, targetNamespace);
            String existingWorkflowId = string(existing.get("workflowId"));
            if (existingWorkflowId != null) {
                result.put("workflowId", existingWorkflowId);
            }
            String existingRunId = string(existing.get("runId"));
            if (existingRunId != null) {
                result.put("runId", existingRunId);
            }
            return result;
        }
        String workflowType = string(action.get("workflowType"));
        String taskQueue = string(action.get("taskQueue"));
        if (workflowType == null || taskQueue == null || targetNamespace == null) {
            record(
                    scheduleNamespaceUuid,
                    scheduleId,
                    fireTimeMs,
                    fireKey,
                    null,
                    null,
                    "FAILED",
                    "Schedule action is incomplete");
            return baseResult(fireTimeMs, fireKey, "FAILED", targetNamespace);
        }
        String template = string(action.get("workflowId"));
        if (template == null) {
            template = "{scheduleId}-{fireTimeEpochMs}";
        }
        String workflowId =
                renderTemplate(template, scheduleId, fireTimeMs, targetNamespace);
        String previousWorkflowId = string(safe.get("previousWorkflowId"));
        String previousRunId = string(safe.get("previousRunId"));
        String previousNamespace = string(safe.get("previousNamespace"));
        if (previousNamespace == null) {
            previousNamespace = targetNamespace;
        }
        boolean conflictTerminate = false;
        String policy =
                overlapPolicy == null || overlapPolicy.isBlank()
                        ? "SKIP"
                        : overlapPolicy.trim().toUpperCase();
        if (previousWorkflowId != null && !previousWorkflowId.isBlank()) {
            String previousStatus = describeStatus(previousNamespace, previousWorkflowId, previousRunId);
            if ("RUNNING".equalsIgnoreCase(previousStatus)) {
                switch (policy) {
                    case "SKIP" -> {
                        record(
                                scheduleNamespaceUuid,
                                scheduleId,
                                fireTimeMs,
                                fireKey,
                                previousWorkflowId,
                                uuidOrNull(previousRunId),
                                "SKIPPED",
                                "Previous run is still open");
                        Map<String, Object> result =
                                baseResult(fireTimeMs, fireKey, "SKIPPED", targetNamespace);
                        result.put("workflowId", previousWorkflowId);
                        if (previousRunId != null) {
                            result.put("runId", previousRunId);
                        }
                        return result;
                    }
                    case "BUFFER_ONE" -> {
                        Map<String, Object> result =
                                baseResult(fireTimeMs, fireKey, "BUFFERED", targetNamespace);
                        result.put("workflowId", previousWorkflowId);
                        if (previousRunId != null) {
                            result.put("runId", previousRunId);
                        }
                        return result;
                    }
                    case "CANCEL_OTHER" -> {
                        cancelPrevious(previousNamespace, previousWorkflowId, previousRunId);
                        if (workflowId.equals(previousWorkflowId)) {
                            Map<String, Object> result =
                                    baseResult(fireTimeMs, fireKey, "BUFFERED", targetNamespace);
                            result.put("workflowId", previousWorkflowId);
                            if (previousRunId != null) {
                                result.put("runId", previousRunId);
                            }
                            return result;
                        }
                    }
                    case "TERMINATE_OTHER" -> {
                        if (workflowId.equals(previousWorkflowId)) {
                            conflictTerminate = true;
                        } else {
                            terminatePrevious(previousNamespace, previousWorkflowId, previousRunId);
                        }
                    }
                    default -> {
                        // Unknown policy defaults to skip.
                        record(
                                scheduleNamespaceUuid,
                                scheduleId,
                                fireTimeMs,
                                fireKey,
                                previousWorkflowId,
                                uuidOrNull(previousRunId),
                                "SKIPPED",
                                "Unknown overlap policy: " + policy);
                        return baseResult(fireTimeMs, fireKey, "SKIPPED", targetNamespace);
                    }
                }
            }
        }
        String reusePolicy = string(action.get("workflowIdReusePolicy"));
        if (reusePolicy == null) {
            reusePolicy = REUSE_ALLOW_DUPLICATE;
        }
        String conflictPolicy =
                conflictTerminate
                        ? CONFLICT_TERMINATE
                        : string(action.get("workflowIdConflictPolicy"));
        if (conflictPolicy == null) {
            conflictPolicy = CONFLICT_FAIL;
        }
        long taskTimeout = longValue(action.get("workflowTaskTimeoutMs"), 10_000);
        if (taskTimeout <= 0) {
            taskTimeout = 10_000;
        }
        long execTimeout = longValue(action.get("workflowExecutionTimeoutMs"), 0);
        long runTimeout = longValue(action.get("workflowRunTimeoutMs"), 0);
        Object inputValue = action.get("input");
        try {
            StartWorkflowExecutionResponse started =
                    client.startWorkflow(
                            targetNamespace,
                            workflowId,
                            workflowType,
                            taskQueue,
                            inputValue,
                            "schedule:" + scheduleId + ":" + fireKey,
                            identity,
                            reusePolicy,
                            conflictPolicy,
                            execTimeout,
                            runTimeout,
                            taskTimeout);
            String runId = started.getRunId();
            record(
                    scheduleNamespaceUuid,
                    scheduleId,
                    fireTimeMs,
                    fireKey,
                    workflowId,
                    uuidOrNull(runId),
                    "STARTED",
                    null);
            Map<String, Object> result =
                    baseResult(fireTimeMs, fireKey, "STARTED", targetNamespace);
            result.put("workflowId", workflowId);
            if (runId != null && !runId.isBlank()) {
                result.put("runId", runId);
            }
            return result;
        } catch (StatusRuntimeException e) {
            if (InternalWorkerClient.isTransient(e)) {
                throw e;
            }
            String message = e.getStatus().getCode() + ": " + e.getStatus().getDescription();
            record(
                    scheduleNamespaceUuid,
                    scheduleId,
                    fireTimeMs,
                    fireKey,
                    workflowId,
                    null,
                    "FAILED",
                    message);
            Map<String, Object> result =
                    baseResult(fireTimeMs, fireKey, "FAILED", targetNamespace);
            result.put("workflowId", workflowId);
            result.put("message", message);
            return result;
        }
    }

    private String describeStatus(String namespace, String workflowId, String runId) {
        try {
            DescribeWorkflowExecutionResponse response =
                    client.describeWorkflow(namespace, workflowId, runId);
            return response.getStatus();
        } catch (StatusRuntimeException e) {
            if (InternalWorkerClient.isNotFound(e)) {
                return null;
            }
            if (InternalWorkerClient.isTransient(e)) {
                throw e;
            }
            return null;
        }
    }

    private void cancelPrevious(String namespace, String workflowId, String runId) {
        try {
            client.requestCancel(
                    namespace, workflowId, runId, "Schedule overlap policy CANCEL_OTHER", identity);
        } catch (StatusRuntimeException e) {
            if (!InternalWorkerClient.isNotFound(e)) {
                throw e;
            }
        }
    }

    private void terminatePrevious(String namespace, String workflowId, String runId) {
        try {
            client.terminate(
                    namespace, workflowId, runId, "Schedule overlap policy TERMINATE_OTHER", identity);
        } catch (StatusRuntimeException e) {
            if (!InternalWorkerClient.isNotFound(e)) {
                throw e;
            }
        }
    }

    private void record(
            UUID scheduleNamespaceId,
            String scheduleId,
            long fireTimeMs,
            String fireKey,
            String workflowId,
            UUID runId,
            String outcome,
            String message) {
        if (!client.scheduleExists(scheduleNamespaceId, scheduleId)) {
            return;
        }
        Map<String, Object> run = new LinkedHashMap<>();
        run.put("namespaceId", scheduleNamespaceId.toString());
        run.put("scheduleId", scheduleId);
        run.put("fireTime", Instant.ofEpochMilli(fireTimeMs).toString());
        run.put("fireKey", fireKey);
        run.put("workflowId", workflowId);
        if (runId != null) {
            run.put("runId", runId.toString());
        }
        run.put("outcome", outcome);
        run.put("message", message);
        run.put("createdAt", clock.instant().toString());
        client.addScheduleRun(run);
    }

    private Map<String, Object> baseResult(
            long fireTimeMs, String fireKey, String outcome, String targetNamespace) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("nowEpochMs", clock.millis());
        result.put("outcome", outcome);
        result.put("fireTimeMs", fireTimeMs);
        result.put("fireKey", fireKey);
        if (targetNamespace != null) {
            result.put("targetNamespace", targetNamespace);
        }
        return result;
    }

    private static String renderTemplate(
            String template, String scheduleId, long fireTimeMs, String namespace) {
        String result = template;
        result = result.replace("{scheduleId}", scheduleId);
        result = result.replace("{fireTimeEpochMs}", String.valueOf(fireTimeMs));
        result = result.replace("{fireTimeIso}", Instant.ofEpochMilli(fireTimeMs).toString());
        result = result.replace("{namespace}", namespace);
        return result;
    }

    private static UUID uuidOrNull(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static Map<String, Object> asMap(Object value) {
        if (!(value instanceof Map<?, ?> map)) {
            return Map.of();
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            result.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        return result;
    }

    private static String string(Object value) {
        if (value == null) {
            return null;
        }
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }

    private static long longValue(Object value, long fallback) {
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
