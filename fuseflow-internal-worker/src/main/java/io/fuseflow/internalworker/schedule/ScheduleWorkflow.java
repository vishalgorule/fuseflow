package io.fuseflow.internalworker.schedule;

import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;

import java.util.Map;

/**
 * Long-lived system workflow that owns one schedule's timers and firing.
 */
@WorkflowInterface
public interface ScheduleWorkflow {

    @WorkflowMethod
    void run(Map<String, Object> input);
}
