package io.fuseflow.sdk.replay;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Replays one history against workflow code and validates command order and shape.
 */
final class ReplaySession {

    static final String SCHEDULE_ACTIVITY_TASK = "ScheduleActivityTask";
    static final String COMPLETE_WORKFLOW_EXECUTION = "CompleteWorkflowExecution";
    static final String FAIL_WORKFLOW_EXECUTION = "FailWorkflowExecution";
    static final String CANCEL_WORKFLOW_EXECUTION = "CancelWorkflowExecution";

    private final Map<Long, ReplayEvent> activityTerminals = new LinkedHashMap<>();
    private final List<RecordedCommand> recordedCommands = new ArrayList<>();
    private final List<ReplayCommand> newCommands = new ArrayList<>();
    private int commandIndex;

    ReplaySession(List<ReplayEvent> history) {
        for (ReplayEvent event : history) {
            switch (event.eventType()) {
                case "ActivityTaskScheduled" -> recordedCommands.add(
                        new RecordedCommand(
                                new ReplayCommand(
                                        SCHEDULE_ACTIVITY_TASK,
                                        activityScheduledAttributes(event.data())),
                                event));
                case "WorkflowExecutionCompleted" -> recordedCommands.add(
                        new RecordedCommand(
                                new ReplayCommand(
                                        COMPLETE_WORKFLOW_EXECUTION,
                                        singleAttribute("result", event.data())),
                                event));
                case "WorkflowExecutionFailed" -> recordedCommands.add(
                        new RecordedCommand(
                                new ReplayCommand(
                                        FAIL_WORKFLOW_EXECUTION,
                                        singleAttribute("failure", event.data())),
                                event));
                case "WorkflowExecutionCanceled" -> recordedCommands.add(
                        new RecordedCommand(
                                new ReplayCommand(
                                        CANCEL_WORKFLOW_EXECUTION,
                                        singleAttribute("details", event.data())),
                                event));
                case "ActivityTaskCompleted",
                     "ActivityTaskFailed",
                     "ActivityTaskCanceled",
                     "ActivityTaskTimedOut" -> {
                    long scheduledEventId = numberValue(event.data().get("scheduledEventId"));
                    if (scheduledEventId > 0) {
                        activityTerminals.put(scheduledEventId, event);
                    }
                }
                default -> {
                    // Other events do not map to a workflow command in M2.
                }
            }
        }
    }

    Object executeActivity(
            String activityId, String activityType, Object input, Class<?> resultType) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("activityId", activityId);
        attributes.put("activityType", activityType);
        attributes.put("input", JsonSupport.jsonValue(input));
        ReplayCommand generated = new ReplayCommand(SCHEDULE_ACTIVITY_TASK, attributes);
        if (commandIndex >= recordedCommands.size()) {
            newCommands.add(generated);
            throw Suspended.INSTANCE;
        }
        RecordedCommand recorded = recordedCommands.get(commandIndex);
        if (!matches(generated, recorded.command())) {
            throw new NonDeterminismException(
                    "Recorded command does not match ScheduleActivityTask at history index "
                            + commandIndex);
        }
        commandIndex++;
        ReplayEvent terminal = activityTerminals.get(recorded.sourceEvent().eventId());
        if (terminal == null) {
            throw Suspended.INSTANCE;
        }
        return activityResult(terminal, resultType);
    }

    void complete(Object result) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("result", JsonSupport.jsonValue(result));
        recordTerminal(new ReplayCommand(COMPLETE_WORKFLOW_EXECUTION, attributes));
    }

    void fail(Throwable failure) {
        Map<String, Object> failureData = new LinkedHashMap<>();
        failureData.put("type", failure.getClass().getName());
        failureData.put("message", failure.getMessage());
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("failure", failureData);
        recordTerminal(new ReplayCommand(FAIL_WORKFLOW_EXECUTION, attributes));
    }

    List<ReplayCommand> newCommands() {
        return List.copyOf(newCommands);
    }

    List<ReplayCommand> recordedCommands() {
        List<ReplayCommand> result = new ArrayList<>(recordedCommands.size());
        for (RecordedCommand recorded : recordedCommands) {
            result.add(recorded.command());
        }
        return result;
    }

    private void recordTerminal(ReplayCommand generated) {
        if (commandIndex < recordedCommands.size()) {
            RecordedCommand recorded = recordedCommands.get(commandIndex);
            if (!matches(generated, recorded.command())) {
                throw new NonDeterminismException(
                        "Recorded command does not match "
                                + generated.commandType()
                                + " at history index "
                                + commandIndex);
            }
            commandIndex++;
        } else {
            newCommands.add(generated);
        }
        if (commandIndex < recordedCommands.size()) {
            throw new NonDeterminismException(
                    "History has more commands than workflow code produced");
        }
    }

    private Object activityResult(ReplayEvent terminal, Class<?> resultType) {
        Object raw = terminal.data().get("result");
        if ("ActivityTaskCompleted".equals(terminal.eventType())) {
            if (raw == null || resultType == null || resultType == Object.class) {
                return raw;
            }
            return JsonSupport.convert(raw, resultType);
        }
        if ("ActivityTaskFailed".equals(terminal.eventType())) {
            throw new ActivityFailureException(
                    "Activity failed", terminal.data().get("failure"));
        }
        if ("ActivityTaskCanceled".equals(terminal.eventType())) {
            throw new ActivityFailureException("Activity canceled", terminal.data());
        }
        throw new ActivityFailureException("Activity timed out", terminal.data());
    }

    private static boolean matches(ReplayCommand generated, ReplayCommand recorded) {
        if (!generated.commandType().equals(recorded.commandType())) {
            return false;
        }
        return switch (generated.commandType()) {
            case SCHEDULE_ACTIVITY_TASK -> attributeEquals(generated, recorded, "activityId")
                    && attributeEquals(generated, recorded, "activityType")
                    && attributeEquals(generated, recorded, "input");
            case COMPLETE_WORKFLOW_EXECUTION -> attributeEquals(generated, recorded, "result");
            case CANCEL_WORKFLOW_EXECUTION -> attributeEquals(generated, recorded, "details");
            default -> true;
        };
    }

    private static boolean attributeEquals(
            ReplayCommand generated, ReplayCommand recorded, String attribute) {
        return JsonSupport.deepEquals(
                generated.attributes().get(attribute), recorded.attributes().get(attribute));
    }

    private static Map<String, Object> activityScheduledAttributes(Map<String, Object> data) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("activityId", data.get("activityId"));
        attributes.put("activityType", data.get("activityType"));
        attributes.put("taskQueue", data.get("taskQueue"));
        attributes.put("input", data.get("input"));
        return attributes;
    }

    private static Map<String, Object> singleAttribute(String name, Map<String, Object> data) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put(name, data.get(name));
        return attributes;
    }

    private static long numberValue(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value == null) {
            return 0;
        }
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private record RecordedCommand(ReplayCommand command, ReplayEvent sourceEvent) {
    }

    private static final class Suspended extends Error {
        static final Suspended INSTANCE = new Suspended();

        private Suspended() {
            super("Workflow task suspended while waiting for an activity result", null, false, false);
        }
    }

    static boolean isSuspended(Throwable error) {
        return error instanceof Suspended;
    }
}
