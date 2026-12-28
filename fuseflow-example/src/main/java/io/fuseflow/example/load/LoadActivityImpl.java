package io.fuseflow.example.load;

import io.fuseflow.sdk.worker.ActivityContext;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Fast load activity that records a heartbeat and returns the step number.
 */
public final class LoadActivityImpl implements LoadActivity {

    @Override
    public Map<String, Object> step(Map<String, Object> input) {
        Object step = input == null ? null : input.get("step");
        ActivityContext.current().heartbeat(Map.of("step", step == null ? 0 : step));
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("done", true);
        result.put("step", step);
        return result;
    }
}
