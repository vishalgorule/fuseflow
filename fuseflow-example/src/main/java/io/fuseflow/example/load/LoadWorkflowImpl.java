package io.fuseflow.example.load;

import io.fuseflow.sdk.workflow.WorkflowContext;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Load workflow with a configurable number of activities, an awaiting-signal state, and a final
 * completion.
 */
public final class LoadWorkflowImpl implements LoadWorkflow {

    private volatile String status = "starting";
    private int steps;
    private String approvedBy;

    @Override
    public Map<String, Object> run(Map<String, Object> input) {
        WorkflowContext context = WorkflowContext.current();
        Object requestedSteps = input == null ? null : input.get("steps");
        steps = requestedSteps instanceof Number number ? number.intValue() : 5;
        if (steps < 1) {
            steps = 1;
        }
        status = "running-steps";
        for (int i = 1; i <= steps; i++) {
            Map<String, Object> activityInput = new LinkedHashMap<>();
            activityInput.put("step", i);
            context.executeActivity(LoadActivity.class, activityInput);
        }
        context.upsertSearchAttributes(Map.of("LoadStatus", "awaiting-signal"));
        status = "awaiting-signal";
        context.awaitSignal("go");
        status = "completed";
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("steps", steps);
        result.put("approvedBy", approvedBy);
        return result;
    }

    @Override
    public String status() {
        return status;
    }

    @Override
    public void go(Map<String, Object> input) {
        Object actor = input == null ? null : input.get("approvedBy");
        if (actor != null) {
            approvedBy = String.valueOf(actor);
        }
    }
}
