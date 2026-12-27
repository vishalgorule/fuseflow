package io.fuseflow.internalworker.schedule;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

/**
 * Applies the overlap policy, starts the target workflow, and records the schedule run.
 */
@ActivityInterface
public interface ScheduleFireActivity {

    @ActivityMethod
    Map<String, Object> fire(Map<String, Object> input);
}
