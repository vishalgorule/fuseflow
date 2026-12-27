package io.fuseflow.internalworker.rebalance;

import io.fuseflow.sdk.workflow.WorkflowContext;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Wakes periodically, runs one rebalance activity pass, and exposes the last result as a query.
 */
public final class RebalanceCoordinatorWorkflowImpl implements RebalanceCoordinatorWorkflow {

    private static final long DEFAULT_INTERVAL_MS = 30_000L;

    private volatile Map<String, Object> lastResult = Map.of("status", "starting");

    @Override
    public void run(Map<String, Object> input) {
        WorkflowContext context = WorkflowContext.current();
        Map<String, Object> config = new LinkedHashMap<>();
        if (input != null) {
            config.putAll(input);
        }
        long intervalMs = longValue(config.get("intervalMs"), DEFAULT_INTERVAL_MS);
        if (intervalMs <= 0) {
            intervalMs = DEFAULT_INTERVAL_MS;
        }
        while (true) {
            Object result = context.executeActivity(RebalanceActivity.class, new LinkedHashMap<>(config));
            Map<String, Object> resultMap = asMap(result);
            Map<String, Object> status = new LinkedHashMap<>();
            status.put("status", "running");
            status.putAll(resultMap);
            lastResult = status;
            context.sleep(Duration.ofMillis(intervalMs));
        }
    }

    @Override
    public Map<String, Object> status() {
        return lastResult;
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
