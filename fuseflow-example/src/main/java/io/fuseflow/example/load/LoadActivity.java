package io.fuseflow.example.load;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

/**
 * Example activity used by the mixed local load test.
 */
@ActivityInterface
public interface LoadActivity {

    @ActivityMethod
    Map<String, Object> step(Map<String, Object> input);
}
