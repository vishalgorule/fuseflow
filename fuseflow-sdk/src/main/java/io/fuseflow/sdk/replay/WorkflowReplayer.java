package io.fuseflow.sdk.replay;

import io.fuseflow.sdk.annotation.WorkflowMethod;
import io.fuseflow.sdk.workflow.WorkflowContext;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;

/**
 * Replays workflow history through workflow code and validates the recorded command sequence.
 */
public final class WorkflowReplayer {

    public ReplayResult replay(Class<?> workflowImplementation, List<ReplayEvent> history) {
        if (workflowImplementation == null) {
            throw new ReplayException("Workflow implementation is required");
        }
        if (history == null || history.isEmpty()) {
            throw new ReplayException("History must contain WorkflowExecutionStarted");
        }
        ReplayEvent started =
                history.stream()
                        .filter(event -> "WorkflowExecutionStarted".equals(event.eventType()))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new ReplayException(
                                                "History must contain WorkflowExecutionStarted"));
        Method method = findWorkflowMethod(workflowImplementation);
        if (method.getParameterCount() > 1) {
            throw new ReplayException(
                    "Workflow method must take zero or one input parameter: " + method.getName());
        }
        Object input = null;
        if (method.getParameterCount() == 1) {
            try {
                input =
                        JsonSupport.convert(
                                started.data().get("input"), method.getParameterTypes()[0]);
            } catch (RuntimeException e) {
                throw new ReplayException("Cannot convert workflow input", e);
            }
        }
        Object instance = instantiate(workflowImplementation);
        ReplaySession session = new ReplaySession(history);
        WorkflowContext context =
                new WorkflowContext(
                        stringValue(started.data().get("workflowId")),
                        stringValue(started.data().get("runId")),
                        session::executeActivity);
        WorkflowContext previous = WorkflowContext.install(context);
        Object result = null;
        Throwable failure = null;
        try {
            method.setAccessible(true);
            result =
                    method.getParameterCount() == 0
                            ? method.invoke(instance)
                            : method.invoke(instance, input);
        } catch (InvocationTargetException e) {
            failure = e.getCause() == null ? e : e.getCause();
        } catch (Throwable e) {
            failure = e;
        } finally {
            WorkflowContext.restore(previous);
        }

        if (failure != null && ReplaySession.isSuspended(failure)) {
            return new ReplayResult(session.newCommands(), session.recordedCommands());
        }
        if (failure instanceof ReplayException replayException) {
            throw replayException;
        }
        if (failure != null) {
            session.fail(failure);
        } else {
            session.complete(result);
        }
        return new ReplayResult(session.newCommands(), session.recordedCommands());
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
        throw new ReplayException(
                "No @WorkflowMethod found on " + implementation.getName());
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
        java.util.List<Class<?>> result = new java.util.ArrayList<>();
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

    private static String stringValue(Object value) {
        return value == null ? "" : String.valueOf(value);
    }
}
