package io.fuseflow.sdk.workflow;

import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.replay.JsonSupport;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * Context available to workflow code during execution and replay. It generates deterministic
 * activity, timer, marker, and child identifiers and routes operations through the workflow
 * engine.
 */
public final class WorkflowContext {

    /**
     * Callback used by the replay engine to schedule or replay an activity.
     */
    public interface ActivityExecutor {
        Object executeActivity(
                String activityId, String activityType, Object input, Class<?> resultType);
    }

    /**
     * Extended engine callbacks for durable timers, signals, markers, child workflows, and
     * cancellation.
     */
    public interface Engine extends ActivityExecutor {
        void scheduleActivity(
                String activityId, String activityType, Object input, ActivityOptions options);

        Object awaitActivityOutcome(String activityId, Class<?> resultType);

        void cancelActivity(String activityId);

        void startTimer(String timerId, long timeoutMs);

        Object awaitTimer(String timerId);

        void cancelTimer(String timerId);

        Object awaitSignal(String signalName, String timerId, Long timeoutMs);

        Instant currentTime();

        Object recordMarker(String markerName, Supplier<Object> valueSupplier);

        void upsertSearchAttributes(Map<String, Object> attributes);

        void scheduleChild(String childWorkflowId, String workflowType, Map<String, Object> attributes);

        Object awaitChildOutcome(String childWorkflowId, Class<?> resultType);

        boolean isActivityDone(String activityId);

        boolean isChildDone(String childWorkflowId);

        Object awaitAny(List<? extends Promise<?>> promises);

        void signalExternalWorkflow(String workflowId, String signalName, Object input);

        void requestCancelExternalWorkflow(String workflowId, String cause);

        void continueAsNew(Object input);

        void cancelWorkflow(Object details);

        boolean isCancellationRequested();
    }

    private static final ThreadLocal<WorkflowContext> CURRENT = new ThreadLocal<>();

    private final String workflowId;
    private final String runId;
    private final ActivityExecutor executor;
    private int activitySequence;
    private int timerSequence;
    private int markerSequence;
    private int childSequence;

    public WorkflowContext(String workflowId, String runId, ActivityExecutor executor) {
        this.workflowId = workflowId;
        this.runId = runId;
        this.executor = executor;
    }

    public static WorkflowContext current() {
        WorkflowContext context = CURRENT.get();
        if (context == null) {
            throw new IllegalStateException("No workflow context is bound to this thread");
        }
        return context;
    }

    public static WorkflowContext install(WorkflowContext context) {
        WorkflowContext previous = CURRENT.get();
        CURRENT.set(context);
        return previous;
    }

    public static void restore(WorkflowContext previous) {
        if (previous == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(previous);
        }
    }

    public String workflowId() {
        return workflowId;
    }

    public String runId() {
        return runId;
    }

    private Engine engine() {
        if (executor instanceof Engine engine) {
            return engine;
        }
        throw new UnsupportedOperationException(
                "This workflow engine does not support the requested WorkflowContext operation");
    }

    public Object executeActivity(String activityType, Object input) {
        return executeActivity(activityType, input, Object.class);
    }

    public <T> T executeActivity(String activityType, Object input, Class<T> resultType) {
        if (activityType == null || activityType.isBlank()) {
            throw new IllegalArgumentException("activityType is required");
        }
        String activityId = "act-" + (++activitySequence);
        Object result =
                executor.executeActivity(
                        activityId, activityType, input, resultType == null ? Object.class : resultType);
        @SuppressWarnings("unchecked")
        T typed = (T) result;
        return typed;
    }

    public Object executeActivity(Class<?> activityInterface, Object input) {
        return executeActivity(activityInterface, input, Object.class);
    }

    public <T> T executeActivity(
            Class<?> activityInterface, Object input, Class<T> resultType) {
        if (activityInterface == null) {
            throw new IllegalArgumentException("activityInterface is required");
        }
        return executeActivity(activityInterface.getSimpleName(), input, resultType);
    }

    public <T> T executeActivity(
            Class<?> activityInterface, ActivityOptions options, Object... args) {
        if (activityInterface == null) {
            throw new IllegalArgumentException("activityInterface is required");
        }
        Promise<T> promise = scheduleActivity(activityInterface, options, args);
        return promise.get();
    }

    public <T> Promise<T> scheduleActivity(Class<?> activityInterface, Object input) {
        return scheduleActivity(activityInterface, ActivityOptions.defaults(), input);
    }

    public <T> Promise<T> scheduleActivity(String activityType, Object input) {
        return scheduleActivity(activityType, ActivityOptions.defaults(), input);
    }

    public <T> Promise<T> scheduleActivity(
            Class<?> activityInterface, ActivityOptions options, Object... args) {
        if (activityInterface == null) {
            throw new IllegalArgumentException("activityInterface is required");
        }
        return scheduleActivity(activityInterface.getSimpleName(), options, args);
    }

    public <T> Promise<T> scheduleActivity(
            String activityType, ActivityOptions options, Object... args) {
        if (activityType == null || activityType.isBlank()) {
            throw new IllegalArgumentException("activityType is required");
        }
        Engine engine = engine();
        String activityId = "act-" + (++activitySequence);
        Object input = packArgs(args);
        engine.scheduleActivity(
                activityId,
                activityType,
                input,
                options == null ? ActivityOptions.defaults() : options);
        return new Promise<>(
                new Promise.Getter<>() {
                    @Override
                    @SuppressWarnings("unchecked")
                    public T get() {
                        return (T) engine.awaitActivityOutcome(activityId, Object.class);
                    }

                    @Override
                    public boolean isDone() {
                        return engine.isActivityDone(activityId);
                    }

                    @Override
                    public void cancel() {
                        engine.cancelActivity(activityId);
                    }
                });
    }

    private static Object packArgs(Object[] args) {
        if (args == null || args.length == 0) {
            return null;
        }
        if (args.length == 1) {
            return args[0];
        }
        List<Object> values = new ArrayList<>(args.length);
        for (Object arg : args) {
            values.add(arg);
        }
        return values;
    }

    public TimerHandle startTimer(Duration duration) {
        if (duration == null) {
            throw new IllegalArgumentException("duration is required");
        }
        long timeoutMs = Math.max(1, duration.toMillis());
        String timerId = "timer-" + (++timerSequence);
        engine().startTimer(timerId, timeoutMs);
        return new TimerHandle(timerId, this);
    }

    public void sleep(Duration duration) {
        if (duration == null || duration.isNegative() || duration.isZero()) {
            return;
        }
        TimerHandle handle = startTimer(duration);
        if (!awaitTimer(handle)) {
            handle.cancel();
        }
    }

    public void sleepUntil(Instant until) {
        if (until == null) {
            throw new IllegalArgumentException("until is required");
        }
        Duration delay = Duration.between(currentTime(), until);
        if (delay.isNegative() || delay.isZero()) {
            return;
        }
        sleep(delay);
    }

    public boolean awaitTimer(TimerHandle handle) {
        if (handle == null) {
            throw new IllegalArgumentException("handle is required");
        }
        return Boolean.TRUE.equals(engine().awaitTimer(handle.timerId()));
    }

    public void cancelTimer(TimerHandle handle) {
        if (handle == null) {
            throw new IllegalArgumentException("handle is required");
        }
        engine().cancelTimer(handle.timerId());
    }

    public Object awaitSignal(String signalName) {
        return awaitSignal(signalName, null);
    }

    public Object awaitSignal(String signalName, Duration timeout) {
        if (signalName == null || signalName.isBlank()) {
            throw new IllegalArgumentException("signalName is required");
        }
        if (timeout == null) {
            return engine().awaitSignal(signalName, null, null);
        }
        long timeoutMs = Math.max(0, timeout.toMillis());
        if (timeoutMs <= 0) {
            return engine().awaitSignal(signalName, null, 0L);
        }
        String timerId = "timer-" + (++timerSequence);
        return engine().awaitSignal(signalName, timerId, timeoutMs);
    }

    public Instant currentTime() {
        return engine().currentTime();
    }

    public double random() {
        Engine engine = engine();
        String markerName = "random-" + (++markerSequence);
        Object value =
                engine.recordMarker(
                        markerName, () -> ThreadLocalRandom.current().nextDouble());
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        return 0.0;
    }

    public <T> T sideEffect(Supplier<T> supplier) {
        if (supplier == null) {
            throw new IllegalArgumentException("supplier is required");
        }
        Engine engine = engine();
        String markerName = "sideEffect-" + (++markerSequence);
        Object value = engine.recordMarker(markerName, () -> JsonSupport.jsonValue(supplier.get()));
        @SuppressWarnings("unchecked")
        T typed = (T) value;
        return typed;
    }

    public int getVersion(String changeId, int minVersion, int maxVersion) {
        if (changeId == null || changeId.isBlank()) {
            throw new IllegalArgumentException("changeId is required");
        }
        if (minVersion > maxVersion) {
            throw new IllegalArgumentException("minVersion must not exceed maxVersion");
        }
        Engine engine = engine();
        Object value =
                engine.recordMarker(
                        "getVersion:" + changeId, () -> Integer.valueOf(minVersion));
        if (value instanceof Number number) {
            return number.intValue();
        }
        return minVersion;
    }

    public void upsertSearchAttributes(Map<String, ?> attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return;
        }
        Map<String, Object> converted = new LinkedHashMap<>();
        for (Map.Entry<String, ?> entry : attributes.entrySet()) {
            converted.put(entry.getKey(), JsonSupport.jsonValue(entry.getValue()));
        }
        engine().upsertSearchAttributes(converted);
    }

    public <T> Promise<T> startChildWorkflow(
            Class<?> workflowClass, ChildWorkflowOptions options, Object... args) {
        if (workflowClass == null) {
            throw new IllegalArgumentException("workflowClass is required");
        }
        Engine engine = engine();
        ChildWorkflowOptions effective = options == null ? ChildWorkflowOptions.defaults() : options;
        String childWorkflowId =
                effective.workflowId() != null && !effective.workflowId().isBlank()
                        ? effective.workflowId()
                        : workflowId + "-child-" + (++childSequence);
        String workflowType = workflowTypeName(workflowClass);
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("childWorkflowId", childWorkflowId);
        attributes.put("workflowType", workflowType);
        if (effective.taskQueue() != null && !effective.taskQueue().isBlank()) {
            attributes.put("taskQueue", effective.taskQueue());
        }
        attributes.put("input", JsonSupport.jsonValue(packArgs(args)));
        attributes.put("parentClosePolicy", effective.parentClosePolicy().name());
        if (effective.workflowRunTimeout() != null) {
            attributes.put("workflowRunTimeoutMs", effective.workflowRunTimeout().toMillis());
        }
        if (effective.workflowTaskTimeout() != null) {
            attributes.put("workflowTaskTimeoutMs", effective.workflowTaskTimeout().toMillis());
        }
        if (effective.memo() != null) {
            attributes.put("memo", JsonSupport.jsonValue(effective.memo()));
        }
        if (effective.searchAttributes() != null) {
            attributes.put("searchAttributes", JsonSupport.jsonValue(effective.searchAttributes()));
        }
        engine.scheduleChild(childWorkflowId, workflowType, attributes);
        return new Promise<>(
                new Promise.Getter<>() {
                    @Override
                    @SuppressWarnings("unchecked")
                    public T get() {
                        return (T) engine.awaitChildOutcome(childWorkflowId, Object.class);
                    }

                    @Override
                    public boolean isDone() {
                        return engine.isChildDone(childWorkflowId);
                    }
                });
    }

    public void signalExternalWorkflow(
            String targetWorkflowId, String signalName, Object... args) {
        if (targetWorkflowId == null || targetWorkflowId.isBlank()) {
            throw new IllegalArgumentException("workflowId is required");
        }
        if (signalName == null || signalName.isBlank()) {
            throw new IllegalArgumentException("signalName is required");
        }
        engine().signalExternalWorkflow(targetWorkflowId, signalName, JsonSupport.jsonValue(packArgs(args)));
    }

    public void requestCancelExternalWorkflow(String targetWorkflowId) {
        if (targetWorkflowId == null || targetWorkflowId.isBlank()) {
            throw new IllegalArgumentException("workflowId is required");
        }
        engine().requestCancelExternalWorkflow(targetWorkflowId, "requested by workflow");
    }

    public void continueAsNew(Object input) {
        engine().continueAsNew(JsonSupport.jsonValue(input));
    }

    public void cancelWorkflow() {
        cancelWorkflow(null);
    }

    public void cancelWorkflow(Object details) {
        engine().cancelWorkflow(JsonSupport.jsonValue(details));
    }

    public boolean isCancellationRequested() {
        return engine().isCancellationRequested();
    }

    Object awaitAny(List<? extends Promise<?>> promises) {
        return engine().awaitAny(promises);
    }

    private static String workflowTypeName(Class<?> implementation) {
        for (Class<?> type : allInterfaces(implementation)) {
            if (type.isAnnotationPresent(WorkflowInterface.class)) {
                return type.getSimpleName();
            }
        }
        if (implementation.isAnnotationPresent(WorkflowInterface.class)) {
            return implementation.getSimpleName();
        }
        return implementation.getSimpleName();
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
}
