package io.fuseflow.sdk.worker;

import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.replay.ActivityFailureException;
import io.fuseflow.sdk.replay.JsonSupport;
import io.fuseflow.sdk.replay.NonDeterminismException;
import io.fuseflow.sdk.replay.ReplayCommand;
import io.fuseflow.sdk.replay.ReplayEvent;
import io.fuseflow.sdk.replay.ReplayException;
import io.fuseflow.sdk.workflow.WorkflowContext;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * One live workflow execution parked on a workflow thread. Workflow code blocks at each activity
 * call until the result arrives in a later task; sticky tasks resume the parked thread without
 * replaying the full history from the start.
 */
final class LiveWorkflow {

    private static final String SCHEDULE_ACTIVITY_TASK = "ScheduleActivityTask";
    private static final String COMPLETE_WORKFLOW_EXECUTION = "CompleteWorkflowExecution";
    private static final String FAIL_WORKFLOW_EXECUTION = "FailWorkflowExecution";

    private enum Status {
        INITIAL,
        RUNNING,
        HAS_COMMANDS,
        WAITING_RESULT,
        TERMINAL,
        FAILED_TASK,
        CANCELLED
    }

    private record ActivityOutcome(String eventType, Map<String, Object> data) {
    }

    private final Object lock = new Object();
    private final UUID runId;
    private final String workflowId;
    private final String workflowType;
    private final Class<?> workflowClass;
    private final List<ReplayEvent> history;
    private final Map<String, ActivityOutcome> outcomes = new LinkedHashMap<>();
    private final List<ReplayCommand> pendingCommands = new ArrayList<>();

    private Status status = Status.INITIAL;
    private String parkedActivityId;
    private ReplayCommand terminalCommand;
    private Throwable taskFailure;
    private Thread thread;
    private boolean cancelled;

    LiveWorkflow(
            UUID runId,
            String workflowId,
            String workflowType,
            Class<?> workflowClass,
            List<ReplayEvent> history) {
        this.runId = runId;
        this.workflowId = workflowId;
        this.workflowType = workflowType;
        this.workflowClass = workflowClass;
        this.history = new ArrayList<>(history == null ? List.of() : history);
        rebuildOutcomes();
    }

    String workflowType() {
        return workflowType;
    }

    UUID runId() {
        return runId;
    }

    boolean isTerminal() {
        synchronized (lock) {
            return status == Status.TERMINAL || status == Status.FAILED_TASK;
        }
    }

    boolean isClosed() {
        synchronized (lock) {
            return cancelled;
        }
    }

    List<ReplayCommand> startTask() {
        synchronized (lock) {
            if (thread != null) {
                throw new IllegalStateException("Workflow has already started");
            }
            thread =
                    Thread.ofVirtual()
                            .name("fuseflow-workflow-" + runId)
                            .start(this::runWorkflow);
            waitForSettled();
            return collectCommands();
        }
    }

    List<ReplayCommand> resumeWithDelta(List<ReplayEvent> delta) {
        synchronized (lock) {
            if (status == Status.CANCELLED || status == Status.FAILED_TASK) {
                return collectCommands();
            }
            long maxEventId = 0;
            for (ReplayEvent event : history) {
                if (event.eventId() > maxEventId) {
                    maxEventId = event.eventId();
                }
            }
            for (ReplayEvent event : delta) {
                if (event.eventId() > maxEventId) {
                    history.add(event);
                    maxEventId = event.eventId();
                }
            }
            rebuildOutcomes();
            if (parkedActivityId != null
                    && outcomes.containsKey(parkedActivityId)
                    && (status == Status.HAS_COMMANDS || status == Status.WAITING_RESULT)) {
                status = Status.RUNNING;
                lock.notifyAll();
                waitForSettled();
            }
            return collectCommands();
        }
    }

    private void waitForSettled() {
        while (status == Status.INITIAL || status == Status.RUNNING) {
            try {
                lock.wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                cancelled = true;
                status = Status.CANCELLED;
                lock.notifyAll();
                return;
            }
        }
    }

    private List<ReplayCommand> collectCommands() {
        if (status == Status.FAILED_TASK) {
            if (taskFailure instanceof NonDeterminismException nonDeterminism) {
                throw nonDeterminism;
            }
            throw new ReplayException(
                    taskFailure == null ? "Workflow task failed" : taskFailure.getMessage(),
                    taskFailure);
        }
        List<ReplayCommand> result = new ArrayList<>();
        if (status == Status.TERMINAL) {
            if (terminalCommand != null) {
                result.add(terminalCommand);
                terminalCommand = null;
            }
        } else if (status == Status.HAS_COMMANDS) {
            result.addAll(pendingCommands);
            pendingCommands.clear();
        }
        return result;
    }

    private void runWorkflow() {
        synchronized (lock) {
            if (cancelled) {
                status = Status.CANCELLED;
                lock.notifyAll();
                return;
            }
            status = Status.RUNNING;
        }
        Object result = null;
        Throwable failure = null;
        Object previousContext = null;
        try {
            ReplayEvent started =
                    history.stream()
                            .filter(event -> "WorkflowExecutionStarted".equals(event.eventType()))
                            .findFirst()
                            .orElse(null);
            Method method = findWorkflowMethod(workflowClass);
            if (method.getParameterCount() > 1) {
                throw new ReplayException(
                        "Workflow method must take zero or one input parameter: "
                                + method.getName());
            }
            Object input = null;
            if (method.getParameterCount() == 1 && started != null) {
                input =
                        JsonSupport.convert(
                                started.data().get("input"),
                                method.getParameterTypes()[0]);
            }
            Object instance = instantiate(workflowClass);
            WorkflowContext context =
                    new WorkflowContext(
                            workflowId,
                            runId.toString(),
                            this::executeActivity);
            WorkflowContext previous = WorkflowContext.install(context);
            previousContext = Boolean.TRUE;
            try {
                method.setAccessible(true);
                result =
                        method.getParameterCount() == 0
                                ? method.invoke(instance)
                                : method.invoke(instance, input);
            } finally {
                WorkflowContext.restore(previous);
            }
        } catch (InvocationTargetException e) {
            failure = e.getCause() == null ? e : e.getCause();
        } catch (Throwable e) {
            failure = e;
        } finally {
            if (previousContext == null) {
                // Context was never installed.
            }
        }
        synchronized (lock) {
            if (cancelled) {
                status = Status.CANCELLED;
                lock.notifyAll();
                return;
            }
            if (failure instanceof NonDeterminismException nonDeterminism) {
                taskFailure = nonDeterminism;
                status = Status.FAILED_TASK;
            } else if (failure != null) {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("failure", failureData(failure));
                terminalCommand =
                        new ReplayCommand(FAIL_WORKFLOW_EXECUTION, attributes);
                status = Status.TERMINAL;
            } else {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("result", JsonSupport.jsonValue(result));
                terminalCommand =
                        new ReplayCommand(COMPLETE_WORKFLOW_EXECUTION, attributes);
                status = Status.TERMINAL;
            }
            lock.notifyAll();
        }
    }

    private Object executeActivity(
            String activityId, String activityType, Object input, Class<?> resultType) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            Object inputJson = JsonSupport.jsonValue(input);
            ReplayEvent recorded = findScheduled(activityId);
            if (recorded != null) {
                Object recordedType = recorded.data().get("activityType");
                if (recordedType != null && !activityType.equals(String.valueOf(recordedType))) {
                    throw new NonDeterminismException(
                            "Recorded activity type does not match for " + activityId);
                }
                if (!JsonSupport.deepEquals(inputJson, recorded.data().get("input"))) {
                    throw new NonDeterminismException(
                            "Recorded activity input does not match for " + activityId);
                }
                ActivityOutcome existing = outcomes.get(activityId);
                if (existing != null) {
                    return outcomeValue(existing, resultType);
                }
            } else {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("activityId", activityId);
                attributes.put("activityType", activityType);
                attributes.put("input", inputJson);
                pendingCommands.add(new ReplayCommand(SCHEDULE_ACTIVITY_TASK, attributes));
            }
            parkedActivityId = activityId;
            status = recorded != null ? Status.WAITING_RESULT : Status.HAS_COMMANDS;
            lock.notifyAll();
            while (!cancelled) {
                ActivityOutcome outcome = outcomes.get(activityId);
                if (outcome != null) {
                    parkedActivityId = null;
                    return outcomeValue(outcome, resultType);
                }
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new WorkflowCancelledException();
                }
            }
            throw new WorkflowCancelledException();
        }
    }

    private ReplayEvent findScheduled(String activityId) {
        for (ReplayEvent event : history) {
            if ("ActivityTaskScheduled".equals(event.eventType())
                    && activityId.equals(String.valueOf(event.data().get("activityId")))) {
                return event;
            }
        }
        return null;
    }

    private void rebuildOutcomes() {
        outcomes.clear();
        Map<Long, String> activityByScheduledId = new LinkedHashMap<>();
        for (ReplayEvent event : history) {
            if ("ActivityTaskScheduled".equals(event.eventType())) {
                long scheduledId = numberValue(event.data().get("scheduledEventId"));
                if (scheduledId <= 0) {
                    scheduledId = event.eventId();
                }
                Object activityId = event.data().get("activityId");
                if (activityId != null) {
                    activityByScheduledId.put(scheduledId, String.valueOf(activityId));
                }
            }
        }
        for (ReplayEvent event : history) {
            String type = event.eventType();
            if (!"ActivityTaskCompleted".equals(type)
                    && !"ActivityTaskFailed".equals(type)
                    && !"ActivityTaskCanceled".equals(type)
                    && !"ActivityTaskTimedOut".equals(type)) {
                continue;
            }
            if ("ActivityTaskFailed".equals(type) || "ActivityTaskTimedOut".equals(type)) {
                Object retryState = event.data().get("retryState");
                if ("RETRY".equals(retryState)) {
                    continue;
                }
            }
            long scheduledId = numberValue(event.data().get("scheduledEventId"));
            String activityId = activityByScheduledId.get(scheduledId);
            if (activityId == null) {
                Object direct = event.data().get("activityId");
                if (direct != null) {
                    activityId = String.valueOf(direct);
                }
            }
            if (activityId != null) {
                outcomes.put(activityId, new ActivityOutcome(type, event.data()));
            }
        }
    }

    private static Object outcomeValue(ActivityOutcome outcome, Class<?> resultType) {
        if ("ActivityTaskCompleted".equals(outcome.eventType())) {
            Object raw = outcome.data().get("result");
            if (raw == null || resultType == null || resultType == Object.class) {
                return raw;
            }
            return JsonSupport.convert(raw, resultType);
        }
        if ("ActivityTaskFailed".equals(outcome.eventType())) {
            Object failure =
                    outcome.data().get("failure") != null
                            ? outcome.data().get("failure")
                            : outcome.data().get("lastFailure");
            throw new ActivityFailureException("Activity failed", failure);
        }
        if ("ActivityTaskCanceled".equals(outcome.eventType())) {
            throw new ActivityFailureException("Activity canceled", outcome.data());
        }
        throw new ActivityFailureException("Activity timed out", outcome.data());
    }

    private static Map<String, Object> failureData(Throwable failure) {
        if (failure instanceof ActivityFailureException activityFailure
                && activityFailure.failure() instanceof Map<?, ?> map) {
            Map<String, Object> result = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                result.put(String.valueOf(entry.getKey()), entry.getValue());
            }
            return result;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("type", failure.getClass().getName());
        result.put("errorType", failure.getClass().getSimpleName());
        result.put("message", failure.getMessage());
        return result;
    }

    private static Method findWorkflowMethod(Class<?> implementation) {
        for (Method method : implementation.getMethods()) {
            if (hasWorkflowMethodAnnotation(implementation, method)) {
                return method;
            }
        }
        for (Method method : implementation.getDeclaredMethods()) {
            if (hasWorkflowMethodAnnotation(implementation, method)) {
                return method;
            }
        }
        throw new ReplayException("No @WorkflowMethod found on " + implementation.getName());
    }

    private static boolean hasWorkflowMethodAnnotation(Class<?> implementation, Method method) {
        if (method.isAnnotationPresent(WorkflowMethod.class)) {
            return true;
        }
        for (Class<?> type : allInterfaces(implementation)) {
            try {
                Method interfaceMethod =
                        type.getMethod(method.getName(), method.getParameterTypes());
                if (interfaceMethod.isAnnotationPresent(WorkflowMethod.class)) {
                    return true;
                }
            } catch (NoSuchMethodException ignored) {
                // Method is not declared on this interface.
            }
        }
        return false;
    }

    private static List<Class<?>> allInterfaces(Class<?> type) {
        List<Class<?>> result = new ArrayList<>();
        collectInterfaces(type, result);
        return result;
    }

    private static void collectInterfaces(Class<?> type, List<Class<?>> result) {
        if (type == null) {
            return;
        }
        for (Class<?> iface : type.getInterfaces()) {
            if (!result.contains(iface)) {
                result.add(iface);
                collectInterfaces(iface, result);
            }
        }
        collectInterfaces(type.getSuperclass(), result);
    }

    private static Object instantiate(Class<?> implementation) {
        try {
            Constructor<?> constructor = implementation.getDeclaredConstructor();
            constructor.setAccessible(true);
            return constructor.newInstance();
        } catch (ReflectiveOperationException e) {
            throw new ReplayException(
                    "Cannot create workflow implementation " + implementation.getName(), e);
        }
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

    void close() {
        synchronized (lock) {
            cancelled = true;
            lock.notifyAll();
            if (thread != null) {
                thread.interrupt();
            }
        }
    }

    private static final class WorkflowCancelledException extends RuntimeException {
        private WorkflowCancelledException() {
            super("Workflow execution was closed on this worker");
        }
    }
}
