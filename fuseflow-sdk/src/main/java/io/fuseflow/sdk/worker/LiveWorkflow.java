package io.fuseflow.sdk.worker;

import io.fuseflow.sdk.annotation.QueryMethod;
import io.fuseflow.sdk.annotation.SignalMethod;
import io.fuseflow.sdk.annotation.UpdateMethod;
import io.fuseflow.sdk.annotation.UpdateValidator;
import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.replay.ActivityFailureException;
import io.fuseflow.sdk.replay.JsonSupport;
import io.fuseflow.sdk.replay.NonDeterminismException;
import io.fuseflow.sdk.replay.ReplayCommand;
import io.fuseflow.sdk.replay.ReplayEvent;
import io.fuseflow.sdk.replay.ReplayException;
import io.fuseflow.sdk.workflow.ActivityOptions;
import io.fuseflow.sdk.workflow.ChildWorkflowFailureException;
import io.fuseflow.sdk.workflow.Promise;
import io.fuseflow.sdk.workflow.WorkflowCancellationException;
import io.fuseflow.sdk.workflow.WorkflowContext;

import java.lang.annotation.Annotation;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * One live workflow execution parked on a workflow thread. Workflow code blocks at each
 * asynchronous operation until the result arrives in a later task; sticky tasks resume the
 * parked thread without replaying the full history from the start.
 */
final class LiveWorkflow implements WorkflowContext.Engine {

    private static final String SCHEDULE_ACTIVITY_TASK = "ScheduleActivityTask";
    private static final String REQUEST_CANCEL_ACTIVITY_TASK = "RequestCancelActivityTask";
    private static final String COMPLETE_WORKFLOW_EXECUTION = "CompleteWorkflowExecution";
    private static final String FAIL_WORKFLOW_EXECUTION = "FailWorkflowExecution";
    private static final String CANCEL_WORKFLOW_EXECUTION = "CancelWorkflowExecution";
    private static final String CONTINUE_AS_NEW_WORKFLOW_EXECUTION = "ContinueAsNewWorkflowExecution";
    private static final String START_TIMER = "StartTimer";
    private static final String CANCEL_TIMER = "CancelTimer";
    private static final String RECORD_MARKER = "RecordMarker";
    private static final String UPSERT_WORKFLOW_SEARCH_ATTRIBUTES = "UpsertWorkflowSearchAttributes";
    private static final String START_CHILD_WORKFLOW_EXECUTION = "StartChildWorkflowExecution";
    private static final String SIGNAL_EXTERNAL_WORKFLOW_EXECUTION = "SignalExternalWorkflowExecution";
    private static final String REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION =
            "RequestCancelExternalWorkflowExecution";
    private static final String COMPLETE_WORKFLOW_UPDATE = "CompleteWorkflowUpdate";
    private static final String REJECT_WORKFLOW_UPDATE = "RejectWorkflowUpdate";

    private static final Object ABSENT = new Object();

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

    private record ChildOutcome(String eventType, Map<String, Object> data) {
    }

    private final Object lock = new Object();
    private final UUID runId;
    private final String workflowId;
    private final String workflowType;
    private final Class<?> workflowClass;
    private final List<ReplayEvent> history;
    private final Map<String, ActivityOutcome> outcomes = new LinkedHashMap<>();
    private final Map<String, String> timerOutcomes = new LinkedHashMap<>();
    private final Map<String, ChildOutcome> childOutcomes = new LinkedHashMap<>();
    private final List<ReplayCommand> pendingCommands = new ArrayList<>();
    private final Map<String, Integer> commandOccurrences = new LinkedHashMap<>();
    private final Set<Long> consumedSignalEventIds = new HashSet<>();
    private final Set<Long> deliveredSignalEventIds = new HashSet<>();
    private final Set<String> cancelExemptActivities = new HashSet<>();
    private final Set<String> cancelExemptChildren = new HashSet<>();

    private Status status = Status.INITIAL;
    private ReplayCommand terminalCommand;
    private Throwable taskFailure;
    private Thread thread;
    private boolean cancelled;
    private Object instance;
    private WorkflowContext workflowContext;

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
            List<ReplayEvent> added = new ArrayList<>();
            for (ReplayEvent event : delta) {
                if (event.eventId() > maxEventId) {
                    history.add(event);
                    added.add(event);
                    maxEventId = event.eventId();
                }
            }
            rebuildOutcomes();
            if (instance != null) {
                deliverSignalsLocked(added);
            }
            if (status == Status.HAS_COMMANDS || status == Status.WAITING_RESULT) {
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
            result.addAll(pendingCommands);
            pendingCommands.clear();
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
            Object created = instantiate(workflowClass);
            WorkflowContext context =
                    new WorkflowContext(workflowId, runId.toString(), this);
            synchronized (lock) {
                this.instance = created;
                this.workflowContext = context;
            }
            WorkflowContext previous = WorkflowContext.install(context);
            try {
                synchronized (lock) {
                    deliverSignalsLocked(history);
                    replayUpdatesLocked(history);
                }
                method.setAccessible(true);
                result =
                        method.getParameterCount() == 0
                                ? method.invoke(created)
                                : method.invoke(created, input);
            } finally {
                WorkflowContext.restore(previous);
            }
        } catch (InvocationTargetException e) {
            failure = e.getCause() == null ? e : e.getCause();
        } catch (Throwable e) {
            failure = e;
        }
        synchronized (lock) {
            if (cancelled) {
                status = Status.CANCELLED;
                lock.notifyAll();
                return;
            }
            if (failure instanceof ContinueAsNewSignal continueAsNew) {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("input", continueAsNew.input);
                terminalCommand =
                        new ReplayCommand(CONTINUE_AS_NEW_WORKFLOW_EXECUTION, attributes);
                status = Status.TERMINAL;
            } else if (failure instanceof CancelWorkflowSignal cancelWorkflow) {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("details", cancelWorkflow.details);
                terminalCommand = new ReplayCommand(CANCEL_WORKFLOW_EXECUTION, attributes);
                status = Status.TERMINAL;
            } else if (failure instanceof WorkflowCancellationException) {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("details", null);
                terminalCommand = new ReplayCommand(CANCEL_WORKFLOW_EXECUTION, attributes);
                status = Status.TERMINAL;
            } else if (failure instanceof NonDeterminismException nonDeterminism) {
                taskFailure = nonDeterminism;
                status = Status.FAILED_TASK;
            } else if (failure != null) {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("failure", failureData(failure));
                terminalCommand = new ReplayCommand(FAIL_WORKFLOW_EXECUTION, attributes);
                status = Status.TERMINAL;
            } else {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("result", JsonSupport.jsonValue(result));
                terminalCommand = new ReplayCommand(COMPLETE_WORKFLOW_EXECUTION, attributes);
                status = Status.TERMINAL;
            }
            lock.notifyAll();
        }
    }

    private Object waitUntil(Supplier<Object> ready) {
        synchronized (lock) {
            while (true) {
                if (cancelled) {
                    throw new WorkflowCancelledException();
                }
                Object value = ready.get();
                if (value != ABSENT) {
                    return value;
                }
                status = pendingCommands.isEmpty() ? Status.WAITING_RESULT : Status.HAS_COMMANDS;
                lock.notifyAll();
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new WorkflowCancelledException();
                }
            }
        }
    }

    @Override
    public Object executeActivity(
            String activityId, String activityType, Object input, Class<?> resultType) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            Object inputJson = JsonSupport.jsonValue(input);
            ReplayEvent recorded = findScheduled(activityId);
            if (recorded != null) {
                validateRecordedActivity(recorded, activityId, activityType, inputJson);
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
                if (isCancellationRequestedLocked()) {
                    cancelExemptActivities.add(activityId);
                }
            }
        }
        return awaitActivityOutcome(activityId, resultType);
    }

    @Override
    public void scheduleActivity(
            String activityId, String activityType, Object input, ActivityOptions options) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            Object inputJson = JsonSupport.jsonValue(input);
            ReplayEvent recorded = findScheduled(activityId);
            if (recorded != null) {
                validateRecordedActivity(recorded, activityId, activityType, inputJson);
                return;
            }
            if (hasPendingCommand(SCHEDULE_ACTIVITY_TASK, "activityId", activityId)) {
                return;
            }
            Map<String, Object> attributes = new LinkedHashMap<>();
            attributes.put("activityId", activityId);
            attributes.put("activityType", activityType);
            attributes.put("input", inputJson);
            if (options != null) {
                if (options.taskQueue() != null && !options.taskQueue().isBlank()) {
                    attributes.put("taskQueue", options.taskQueue());
                }
                if (options.startToCloseTimeout() != null
                        && options.startToCloseTimeout().toMillis() > 0) {
                    attributes.put("startToCloseTimeoutMs", options.startToCloseTimeout().toMillis());
                }
                if (options.scheduleToCloseTimeout() != null
                        && options.scheduleToCloseTimeout().toMillis() > 0) {
                    attributes.put(
                            "scheduleToCloseTimeoutMs", options.scheduleToCloseTimeout().toMillis());
                }
                if (options.scheduleToStartTimeout() != null
                        && options.scheduleToStartTimeout().toMillis() > 0) {
                    attributes.put(
                            "scheduleToStartTimeoutMs", options.scheduleToStartTimeout().toMillis());
                }
                if (options.heartbeatTimeout() != null
                        && options.heartbeatTimeout().toMillis() > 0) {
                    attributes.put("heartbeatTimeoutMs", options.heartbeatTimeout().toMillis());
                }
                if (options.retryPolicy() != null && !options.retryPolicy().isEmpty()) {
                    attributes.put("retryPolicy", JsonSupport.jsonValue(options.retryPolicy()));
                }
                if (options.idempotencyKey() != null && !options.idempotencyKey().isBlank()) {
                    attributes.put("idempotencyKey", options.idempotencyKey());
                }
            }
            pendingCommands.add(new ReplayCommand(SCHEDULE_ACTIVITY_TASK, attributes));
            if (isCancellationRequestedLocked()) {
                cancelExemptActivities.add(activityId);
            }
        }
    }

    private void validateRecordedActivity(
            ReplayEvent recorded, String activityId, String activityType, Object inputJson) {
        Object recordedType = recorded.data().get("activityType");
        if (recordedType != null && !activityType.equals(String.valueOf(recordedType))) {
            throw new NonDeterminismException(
                    "Recorded activity type does not match for " + activityId);
        }
        if (!JsonSupport.deepEquals(inputJson, recorded.data().get("input"))) {
            throw new NonDeterminismException(
                    "Recorded activity input does not match for " + activityId);
        }
    }

    @Override
    public Object awaitActivityOutcome(String activityId, Class<?> resultType) {
        return waitUntil(
                () -> {
                    ActivityOutcome outcome = outcomes.get(activityId);
                    if (outcome != null) {
                        return outcomeValue(outcome, resultType);
                    }
                    if (isCancellationRequestedLocked() && !isActivityCancelExempt(activityId)) {
                        throw new WorkflowCancellationException();
                    }
                    return ABSENT;
                });
    }

    private boolean isActivityCancelExempt(String activityId) {
        if (cancelExemptActivities.contains(activityId)) {
            return true;
        }
        ReplayEvent scheduled = findScheduled(activityId);
        long cancelEventId = cancelRequestedEventIdLocked();
        return scheduled != null && cancelEventId > 0 && scheduled.eventId() > cancelEventId;
    }

    @Override
    public void cancelActivity(String activityId) {
        synchronized (lock) {
            if (cancelled || outcomes.containsKey(activityId)) {
                return;
            }
            ReplayEvent scheduled = findScheduled(activityId);
            if (scheduled == null) {
                return;
            }
            long scheduledEventId = scheduled.eventId();
            if (hasEvent(
                    "ActivityTaskCancelRequested",
                    data -> numberValue(data.get("scheduledEventId")) == scheduledEventId)) {
                return;
            }
            if (hasPendingCommand(
                    REQUEST_CANCEL_ACTIVITY_TASK, "scheduledEventId", scheduledEventId)) {
                return;
            }
            Map<String, Object> attributes = new LinkedHashMap<>();
            attributes.put("scheduledEventId", scheduledEventId);
            pendingCommands.add(new ReplayCommand(REQUEST_CANCEL_ACTIVITY_TASK, attributes));
        }
    }

    @Override
    public void startTimer(String timerId, long timeoutMs) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            startTimerLocked(timerId, timeoutMs);
        }
    }

    private void startTimerLocked(String timerId, long timeoutMs) {
        if (timerOutcomes.containsKey(timerId) || findTimerStarted(timerId) != null) {
            return;
        }
        if (hasPendingCommand(START_TIMER, "timerId", timerId)) {
            return;
        }
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("timerId", timerId);
        attributes.put("startToFireTimeoutMs", Math.max(1, timeoutMs));
        pendingCommands.add(new ReplayCommand(START_TIMER, attributes));
    }

    @Override
    public Object awaitTimer(String timerId) {
        return waitUntil(
                () -> {
                    String outcome = timerOutcomes.get(timerId);
                    if ("TimerFired".equals(outcome)) {
                        return Boolean.TRUE;
                    }
                    if ("TimerCanceled".equals(outcome)) {
                        return Boolean.FALSE;
                    }
                    if (isCancellationRequestedLocked()) {
                        return Boolean.FALSE;
                    }
                    return ABSENT;
                });
    }

    @Override
    public void cancelTimer(String timerId) {
        synchronized (lock) {
            if (cancelled || timerOutcomes.containsKey(timerId)) {
                return;
            }
            if (findTimerStarted(timerId) == null) {
                if (!removePendingCommand(START_TIMER, "timerId", timerId)) {
                    return;
                }
                return;
            }
            if (hasEvent("TimerCanceled", data -> timerId.equals(String.valueOf(data.get("timerId"))))) {
                return;
            }
            if (hasPendingCommand(CANCEL_TIMER, "timerId", timerId)) {
                return;
            }
            Map<String, Object> attributes = new LinkedHashMap<>();
            attributes.put("timerId", timerId);
            pendingCommands.add(new ReplayCommand(CANCEL_TIMER, attributes));
        }
    }

    @Override
    public Object awaitSignal(String signalName, String timerId, Long timeoutMs) {
        Set<String> firedBefore = new HashSet<>();
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            for (Map.Entry<String, String> entry : timerOutcomes.entrySet()) {
                if ("TimerFired".equals(entry.getValue())) {
                    firedBefore.add(entry.getKey());
                }
            }
            if (timerId != null && timeoutMs != null && timeoutMs > 0) {
                startTimerLocked(timerId, timeoutMs);
            }
        }
        while (true) {
            synchronized (lock) {
                if (cancelled) {
                    throw new WorkflowCancelledException();
                }
                ReplayEvent signal = findUnconsumedSignal(signalName);
                ReplayEvent timerEvent = timerId == null ? null : findTimerOutcomeEvent(timerId);
                boolean signalFirst =
                        signal != null
                                && (timerEvent == null || signal.eventId() < timerEvent.eventId());
                if (signalFirst) {
                    consumedSignalEventIds.add(signal.eventId());
                    if (timerId != null) {
                        cancelTimer(timerId);
                    }
                    return signal.data().get("input");
                }
                if (timerId != null) {
                    String timerOutcome = timerOutcomes.get(timerId);
                    if ("TimerFired".equals(timerOutcome) || "TimerCanceled".equals(timerOutcome)) {
                        return null;
                    }
                    if (timeoutMs != null && timeoutMs <= 0) {
                        return null;
                    }
                } else {
                    if (timeoutMs != null && timeoutMs <= 0) {
                        return null;
                    }
                    for (Map.Entry<String, String> entry : timerOutcomes.entrySet()) {
                        if ("TimerFired".equals(entry.getValue())
                                && !firedBefore.contains(entry.getKey())) {
                            return null;
                        }
                    }
                }
                if (isCancellationRequestedLocked()) {
                    if (timerId != null) {
                        cancelTimer(timerId);
                    }
                    return null;
                }
                status = pendingCommands.isEmpty() ? Status.WAITING_RESULT : Status.HAS_COMMANDS;
                lock.notifyAll();
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new WorkflowCancelledException();
                }
            }
        }
    }

    private ReplayEvent findTimerOutcomeEvent(String timerId) {
        for (ReplayEvent event : history) {
            if (("TimerFired".equals(event.eventType())
                            || "TimerCanceled".equals(event.eventType()))
                    && timerId.equals(String.valueOf(event.data().get("timerId")))) {
                return event;
            }
        }
        return null;
    }

    private ReplayEvent findUnconsumedSignal(String signalName) {
        for (ReplayEvent event : history) {
            if ("WorkflowExecutionSignaled".equals(event.eventType())
                    && consumedSignalEventIds.contains(event.eventId()) == false
                    && signalName.equals(String.valueOf(event.data().get("signalName")))) {
                return event;
            }
        }
        return null;
    }

    @Override
    public Instant currentTime() {
        synchronized (lock) {
            Instant latest = null;
            for (ReplayEvent event : history) {
                if (event.eventTime() != null
                        && (latest == null || event.eventTime().isAfter(latest))) {
                    latest = event.eventTime();
                }
            }
            return latest == null ? Instant.EPOCH : latest;
        }
    }

    @Override
    public Object recordMarker(String markerName, Supplier<Object> valueSupplier) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            ReplayEvent existing = findMarker(markerName);
            if (existing != null) {
                return existing.data().get("details");
            }
            Object value =
                    valueSupplier == null ? null : JsonSupport.jsonValue(valueSupplier.get());
            Map<String, Object> attributes = new LinkedHashMap<>();
            attributes.put("markerName", markerName);
            attributes.put("details", value);
            pendingCommands.add(new ReplayCommand(RECORD_MARKER, attributes));
            return value;
        }
    }

    @Override
    public void upsertSearchAttributes(Map<String, Object> attributes) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            String key = "upsert:" + JsonSupport.writeJson(attributes);
            if (consumeOrReserveOccurrence(
                    key,
                    event ->
                            "UpsertWorkflowSearchAttributes".equals(event.eventType())
                                    && JsonSupport.deepEquals(
                                            event.data().get("searchAttributes"), attributes))) {
                return;
            }
            Map<String, Object> commandAttributes = new LinkedHashMap<>();
            commandAttributes.put("searchAttributes", attributes);
            pendingCommands.add(
                    new ReplayCommand(UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, commandAttributes));
        }
    }

    @Override
    public void scheduleChild(
            String childWorkflowId, String workflowType, Map<String, Object> attributes) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            ReplayEvent initiated = findChildInitiated(childWorkflowId);
            if (initiated != null) {
                Object recordedType = initiated.data().get("workflowType");
                if (recordedType != null
                        && !workflowType.equals(String.valueOf(recordedType))) {
                    throw new NonDeterminismException(
                            "Recorded child workflow type does not match for " + childWorkflowId);
                }
                return;
            }
            if (hasPendingCommand(START_CHILD_WORKFLOW_EXECUTION, "childWorkflowId", childWorkflowId)) {
                return;
            }
            pendingCommands.add(
                    new ReplayCommand(START_CHILD_WORKFLOW_EXECUTION, new LinkedHashMap<>(attributes)));
            if (isCancellationRequestedLocked()) {
                cancelExemptChildren.add(childWorkflowId);
            }
        }
    }

    @Override
    public Object awaitChildOutcome(String childWorkflowId, Class<?> resultType) {
        return waitUntil(
                () -> {
                    ChildOutcome outcome = childOutcomes.get(childWorkflowId);
                    if (outcome != null) {
                        return childOutcomeValue(outcome, resultType);
                    }
                    if (isCancellationRequestedLocked()
                            && !isChildCancelExempt(childWorkflowId)) {
                        throw new WorkflowCancellationException();
                    }
                    return ABSENT;
                });
    }

    private boolean isChildCancelExempt(String childWorkflowId) {
        if (cancelExemptChildren.contains(childWorkflowId)) {
            return true;
        }
        ReplayEvent initiated = findChildInitiated(childWorkflowId);
        long cancelEventId = cancelRequestedEventIdLocked();
        return initiated != null && cancelEventId > 0 && initiated.eventId() > cancelEventId;
    }

    @Override
    public boolean isActivityDone(String activityId) {
        synchronized (lock) {
            return outcomes.containsKey(activityId);
        }
    }

    @Override
    public boolean isChildDone(String childWorkflowId) {
        synchronized (lock) {
            return childOutcomes.containsKey(childWorkflowId);
        }
    }

    @Override
    public Object awaitAny(List<? extends Promise<?>> promises) {
        return waitUntil(
                () -> {
                    for (Promise<?> promise : promises) {
                        if (promise.isDone()) {
                            return promise.get();
                        }
                    }
                    for (Promise<?> promise : promises) {
                        if (promise.isFailed()) {
                            return promise.get();
                        }
                    }
                    if (isCancellationRequestedLocked()) {
                        throw new WorkflowCancellationException();
                    }
                    return ABSENT;
                });
    }

    private static Object childOutcomeValue(ChildOutcome outcome, Class<?> resultType) {
        switch (outcome.eventType()) {
            case "ChildWorkflowExecutionCompleted" -> {
                Object raw = outcome.data().get("result");
                if (raw == null || resultType == null || resultType == Object.class) {
                    return raw;
                }
                return JsonSupport.convert(raw, resultType);
            }
            case "ChildWorkflowExecutionFailed",
                 "StartChildWorkflowExecutionFailed" -> {
                Object failure =
                        outcome.data().get("failure") != null
                                ? outcome.data().get("failure")
                                : outcome.data().get("cause");
                throw new ChildWorkflowFailureException("Child workflow failed", failure);
            }
            case "ChildWorkflowExecutionCanceled" -> throw new ChildWorkflowFailureException(
                    "Child workflow canceled", outcome.data());
            case "ChildWorkflowExecutionTimedOut" -> throw new ChildWorkflowFailureException(
                    "Child workflow timed out", outcome.data());
            default -> throw new ChildWorkflowFailureException(
                    "Child workflow terminated", outcome.data());
        }
    }

    @Override
    public void signalExternalWorkflow(String targetWorkflowId, String signalName, Object input) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            String key =
                    "extsignal:"
                            + targetWorkflowId
                            + ":"
                            + signalName
                            + ":"
                            + JsonSupport.writeJson(input);
            if (consumeOrReserveOccurrence(
                    key,
                    event ->
                            "SignalExternalWorkflowExecutionInitiated".equals(event.eventType())
                                    && targetWorkflowId.equals(
                                            String.valueOf(event.data().get("workflowId")))
                                    && signalName.equals(
                                            String.valueOf(event.data().get("signalName")))
                                    && JsonSupport.deepEquals(event.data().get("input"), input))) {
                return;
            }
            Map<String, Object> attributes = new LinkedHashMap<>();
            attributes.put("workflowId", targetWorkflowId);
            attributes.put("signalName", signalName);
            attributes.put("input", input);
            pendingCommands.add(
                    new ReplayCommand(SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, attributes));
        }
    }

    @Override
    public void requestCancelExternalWorkflow(String targetWorkflowId, String cause) {
        synchronized (lock) {
            if (cancelled) {
                throw new WorkflowCancelledException();
            }
            String key = "extcancel:" + targetWorkflowId;
            if (consumeOrReserveOccurrence(
                    key,
                    event ->
                            "RequestCancelExternalWorkflowExecutionInitiated"
                                            .equals(event.eventType())
                                    && targetWorkflowId.equals(
                                            String.valueOf(event.data().get("workflowId"))))) {
                return;
            }
            Map<String, Object> attributes = new LinkedHashMap<>();
            attributes.put("workflowId", targetWorkflowId);
            attributes.put("cause", cause);
            pendingCommands.add(
                    new ReplayCommand(REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION, attributes));
        }
    }

    @Override
    public void continueAsNew(Object input) {
        synchronized (lock) {
            throw new ContinueAsNewSignal(input);
        }
    }

    @Override
    public void cancelWorkflow(Object details) {
        throw new CancelWorkflowSignal(details);
    }

    @Override
    public boolean isCancellationRequested() {
        synchronized (lock) {
            return isCancellationRequestedLocked();
        }
    }

    private boolean isCancellationRequestedLocked() {
        return hasEvent("WorkflowExecutionCancelRequested", data -> true);
    }

    private long cancelRequestedEventIdLocked() {
        long eventId = 0;
        for (ReplayEvent event : history) {
            if ("WorkflowExecutionCancelRequested".equals(event.eventType())
                    && event.eventId() > eventId) {
                eventId = event.eventId();
            }
        }
        return eventId;
    }

    private boolean consumeOrReserveOccurrence(String key, Predicate<ReplayEvent> match) {
        int consumed = commandOccurrences.getOrDefault(key, 0);
        int matches = 0;
        for (ReplayEvent event : history) {
            if (match.test(event)) {
                matches++;
            }
        }
        if (matches > consumed) {
            commandOccurrences.put(key, consumed + 1);
            return true;
        }
        commandOccurrences.put(key, consumed + 1);
        return false;
    }

    private boolean hasEvent(String eventType, Predicate<Map<String, Object>> dataMatch) {
        for (ReplayEvent event : history) {
            if (eventType.equals(event.eventType()) && dataMatch.test(event.data())) {
                return true;
            }
        }
        return false;
    }

    private ReplayEvent findMarker(String markerName) {
        for (ReplayEvent event : history) {
            if ("MarkerRecorded".equals(event.eventType())
                    && markerName.equals(String.valueOf(event.data().get("markerName")))) {
                return event;
            }
        }
        return null;
    }

    private ReplayEvent findTimerStarted(String timerId) {
        for (ReplayEvent event : history) {
            if ("TimerStarted".equals(event.eventType())
                    && timerId.equals(String.valueOf(event.data().get("timerId")))) {
                return event;
            }
        }
        return null;
    }

    private ReplayEvent findChildInitiated(String childWorkflowId) {
        for (ReplayEvent event : history) {
            if ("StartChildWorkflowExecutionInitiated".equals(event.eventType())
                    && childWorkflowId.equals(
                            String.valueOf(event.data().get("childWorkflowId")))) {
                return event;
            }
        }
        return null;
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

    private boolean hasPendingCommand(String type, String key, Object expected) {
        for (ReplayCommand command : pendingCommands) {
            if (type.equals(command.commandType())
                    && JsonSupport.deepEquals(command.attributes().get(key), expected)) {
                return true;
            }
        }
        return false;
    }

    private boolean removePendingCommand(String type, String key, Object expected) {
        for (int i = 0; i < pendingCommands.size(); i++) {
            ReplayCommand command = pendingCommands.get(i);
            if (type.equals(command.commandType())
                    && JsonSupport.deepEquals(command.attributes().get(key), expected)) {
                pendingCommands.remove(i);
                return true;
            }
        }
        return false;
    }

    private void rebuildOutcomes() {
        outcomes.clear();
        timerOutcomes.clear();
        childOutcomes.clear();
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
        for (ReplayEvent event : history) {
            String type = event.eventType();
            if ("TimerFired".equals(type) || "TimerCanceled".equals(type)) {
                Object timerId = event.data().get("timerId");
                if (timerId != null) {
                    timerOutcomes.put(String.valueOf(timerId), type);
                }
            }
        }
        Map<Long, String> childByInitiatedId = new LinkedHashMap<>();
        for (ReplayEvent event : history) {
            if ("StartChildWorkflowExecutionInitiated".equals(event.eventType())) {
                Object childId = event.data().get("childWorkflowId");
                if (childId != null) {
                    childByInitiatedId.put(event.eventId(), String.valueOf(childId));
                }
            }
        }
        for (ReplayEvent event : history) {
            String type = event.eventType();
            if ("StartChildWorkflowExecutionFailed".equals(type)) {
                Object childId = event.data().get("workflowId");
                if (childId == null) {
                    childId = childByInitiatedId.get(numberValue(event.data().get("initiatedEventId")));
                }
                if (childId != null) {
                    childOutcomes.put(String.valueOf(childId), new ChildOutcome(type, event.data()));
                }
                continue;
            }
            if (!"ChildWorkflowExecutionCompleted".equals(type)
                    && !"ChildWorkflowExecutionFailed".equals(type)
                    && !"ChildWorkflowExecutionCanceled".equals(type)
                    && !"ChildWorkflowExecutionTimedOut".equals(type)
                    && !"ChildWorkflowExecutionTerminated".equals(type)) {
                continue;
            }
            long initiatedId = numberValue(event.data().get("initiatedEventId"));
            String childId = childByInitiatedId.get(initiatedId);
            if (childId != null) {
                childOutcomes.put(childId, new ChildOutcome(type, event.data()));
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

    private void deliverSignalsLocked(List<ReplayEvent> events) {
        if (events == null || events.isEmpty() || instance == null) {
            return;
        }
        for (ReplayEvent event : events) {
            if (!"WorkflowExecutionSignaled".equals(event.eventType())
                    || deliveredSignalEventIds.contains(event.eventId())) {
                continue;
            }
            String signalName = String.valueOf(event.data().get("signalName"));
            Method handler = findAnnotatedMethod(workflowClass, SignalMethod.class, signalName);
            if (handler == null) {
                continue;
            }
            try {
                handler.setAccessible(true);
                invokeWithInput(handler, instance, event.data().get("input"));
                deliveredSignalEventIds.add(event.eventId());
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (cause instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new ReplayException("Signal handler failed: " + signalName, cause);
            } catch (IllegalAccessException e) {
                throw new ReplayException("Signal handler not accessible: " + signalName, e);
            }
        }
    }

    private void replayUpdatesLocked(List<ReplayEvent> events) {
        if (events == null || events.isEmpty() || instance == null) {
            return;
        }
        Map<String, Map<String, Object>> acceptedById = new LinkedHashMap<>();
        for (ReplayEvent event : events) {
            if ("WorkflowExecutionUpdateAccepted".equals(event.eventType())) {
                Object updateId = event.data().get("updateId");
                if (updateId != null) {
                    acceptedById.put(String.valueOf(updateId), event.data());
                }
            }
        }
        for (ReplayEvent event : events) {
            if (!"WorkflowExecutionUpdateCompleted".equals(event.eventType())) {
                continue;
            }
            Object updateId = event.data().get("updateId");
            if (updateId == null) {
                continue;
            }
            Map<String, Object> accepted = acceptedById.get(String.valueOf(updateId));
            Map<String, Object> source = accepted != null ? accepted : event.data();
            String updateName =
                    source.get("updateName") == null
                            ? null
                            : String.valueOf(source.get("updateName"));
            if (updateName == null) {
                continue;
            }
            Method handler = findAnnotatedMethod(workflowClass, UpdateMethod.class, updateName);
            if (handler == null) {
                continue;
            }
            try {
                handler.setAccessible(true);
                invokeWithInput(handler, instance, source.get("input"));
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (cause instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new ReplayException("Update handler failed during replay: " + updateName, cause);
            } catch (IllegalAccessException e) {
                throw new ReplayException("Update handler not accessible: " + updateName, e);
            }
        }
    }

    Object handleQuery(String queryType, Object args) {
        synchronized (lock) {
            if (instance == null) {
                throw new ReplayException("Workflow has not started");
            }
            Method handler = findAnnotatedMethod(workflowClass, QueryMethod.class, queryType);
            if (handler == null) {
                throw new IllegalArgumentException("Unknown query type: " + queryType);
            }
            try {
                handler.setAccessible(true);
                return invokeWithInput(handler, instance, args);
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (cause instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new ReplayException("Query handler failed: " + queryType, cause);
            } catch (IllegalAccessException e) {
                throw new ReplayException("Query handler not accessible: " + queryType, e);
            }
        }
    }

    ReplayCommand processUpdate(String updateId, String updateName, Object input) {
        synchronized (lock) {
            if (instance == null) {
                return rejectUpdate(
                        updateId,
                        Map.of(
                                "errorType", "WorkflowNotStarted",
                                "message", "Workflow has not started"));
            }
            Method validator = findUpdateValidator(updateName);
            if (validator != null) {
                try {
                    validator.setAccessible(true);
                    Object validated = invokeWithInput(validator, instance, input);
                    if (Boolean.FALSE.equals(validated)) {
                        return rejectUpdate(
                                updateId,
                                Map.of(
                                        "errorType", "UpdateValidationFailed",
                                        "message", "Update validation failed: " + updateName));
                    }
                } catch (InvocationTargetException e) {
                    Throwable cause = e.getCause() == null ? e : e.getCause();
                    return rejectUpdate(updateId, failureData(cause));
                } catch (RuntimeException | IllegalAccessException e) {
                    return rejectUpdate(updateId, failureData(e));
                }
            }
            Method handler = findAnnotatedMethod(workflowClass, UpdateMethod.class, updateName);
            if (handler == null) {
                return rejectUpdate(
                        updateId,
                        Map.of(
                                "errorType", "UnknownUpdateType",
                                "message", "Unknown update handler: " + updateName));
            }
            try {
                handler.setAccessible(true);
                Object result = invokeWithInput(handler, instance, input);
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put("updateId", updateId);
                attributes.put("updateName", updateName);
                attributes.put("input", input);
                attributes.put("result", JsonSupport.jsonValue(result));
                return new ReplayCommand(COMPLETE_WORKFLOW_UPDATE, attributes);
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                return rejectUpdate(updateId, failureData(cause));
            } catch (RuntimeException | IllegalAccessException e) {
                return rejectUpdate(updateId, failureData(e));
            }
        }
    }

    private static ReplayCommand rejectUpdate(String updateId, Map<String, Object> failure) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("updateId", updateId);
        attributes.put("failure", failure);
        return new ReplayCommand(REJECT_WORKFLOW_UPDATE, attributes);
    }

    private static Object invokeWithInput(Method method, Object target, Object input)
            throws IllegalAccessException, InvocationTargetException {
        if (method.getParameterCount() == 0) {
            return method.invoke(target);
        }
        if (method.getParameterCount() == 1) {
            Class<?> parameterType = method.getParameterTypes()[0];
            Object argument =
                    parameterType == Object.class || input == null
                            ? input
                            : JsonSupport.convert(input, parameterType);
            return method.invoke(target, argument);
        }
        List<?> values = input instanceof List<?> list ? list : List.of();
        Object[] arguments = new Object[method.getParameterCount()];
        Class<?>[] parameterTypes = method.getParameterTypes();
        for (int i = 0; i < arguments.length; i++) {
            Object value = i < values.size() ? values.get(i) : null;
            arguments[i] =
                    parameterTypes[i] == Object.class || value == null
                            ? value
                            : JsonSupport.convert(value, parameterTypes[i]);
        }
        return method.invoke(target, arguments);
    }

    private Method findUpdateValidator(String updateName) {
        List<Method> methods = new ArrayList<>();
        for (Method method : workflowClass.getMethods()) {
            methods.add(method);
        }
        for (Method method : workflowClass.getDeclaredMethods()) {
            if (!methods.contains(method)) {
                methods.add(method);
            }
        }
        for (Method method : methods) {
            UpdateValidator annotation = method.getAnnotation(UpdateValidator.class);
            if (annotation == null) {
                for (Class<?> type : allInterfaces(workflowClass)) {
                    try {
                        Method interfaceMethod =
                                type.getMethod(method.getName(), method.getParameterTypes());
                        annotation = interfaceMethod.getAnnotation(UpdateValidator.class);
                        if (annotation != null) {
                            break;
                        }
                    } catch (NoSuchMethodException ignored) {
                        // Method is not declared on this interface.
                    }
                }
            }
            if (annotation == null) {
                continue;
            }
            if (!annotation.value().isBlank() && annotation.value().equals(updateName)) {
                return method;
            }
            if ((updateName + "Validator").equals(method.getName())) {
                return method;
            }
        }
        return null;
    }

    private static Method findAnnotatedMethod(
            Class<?> implementation, Class<? extends Annotation> annotation, String methodName) {
        List<Method> methods = new ArrayList<>();
        for (Method method : implementation.getMethods()) {
            methods.add(method);
        }
        for (Method method : implementation.getDeclaredMethods()) {
            if (!methods.contains(method)) {
                methods.add(method);
            }
        }
        for (Method method : methods) {
            if (!method.getName().equals(methodName)) {
                continue;
            }
            if (method.isAnnotationPresent(annotation)) {
                return method;
            }
            for (Class<?> type : allInterfaces(implementation)) {
                try {
                    Method interfaceMethod =
                            type.getMethod(method.getName(), method.getParameterTypes());
                    if (interfaceMethod.isAnnotationPresent(annotation)) {
                        return method;
                    }
                } catch (NoSuchMethodException ignored) {
                    // Method is not declared on this interface.
                }
            }
        }
        return null;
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

    private static final class ContinueAsNewSignal extends RuntimeException {
        private final Object input;

        private ContinueAsNewSignal(Object input) {
            super(null, null, false, false);
            this.input = input;
        }
    }

    private static final class CancelWorkflowSignal extends RuntimeException {
        private final Object details;

        private CancelWorkflowSignal(Object details) {
            super(null, null, false, false);
            this.details = details;
        }
    }
}
