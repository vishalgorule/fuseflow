package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.worker.ActivityContext;

import java.util.LinkedHashMap;
import java.util.Map;

public final class ValidateOrderActivityImpl implements ValidateOrderActivity {

    @Override
    public Map<String, Object> validate(Map<String, Object> request) {
        ActivityContext.current().heartbeat(Map.of("step", "validating-order"));
        sleep();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("step", "validate-order");
        result.put("orderId", request == null ? null : request.get("orderId"));
        result.put("valid", true);
        return result;
    }

    static void sleep() {
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
