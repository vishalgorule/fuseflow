package io.fuseflow.internalworker.schedule;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

/**
 * Updates schedule firing state in metadata and returns the activity clock.
 */
@ActivityInterface
public interface ScheduleStateActivity {

    @ActivityMethod
    Map<String, Object> sync(Map<String, Object> input);
}
