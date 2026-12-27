package io.fuseflow.contracts.model;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One command returned by a worker in RespondWorkflowTaskCompleted.
 */
public record WorkflowCommand(String commandType, Map<String, Object> attributes) {

    public WorkflowCommand {
        attributes = attributes == null ? Map.of() : new LinkedHashMap<>(attributes);
    }

    public static WorkflowCommand of(String commandType, Map<String, Object> attributes) {
        return new WorkflowCommand(commandType, attributes);
    }

    public static WorkflowCommand complete(String result) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("result", result);
        return new WorkflowCommand("CompleteWorkflowExecution", attributes);
    }
}
