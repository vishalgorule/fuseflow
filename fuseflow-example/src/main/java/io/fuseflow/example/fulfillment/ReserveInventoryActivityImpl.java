package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.worker.ActivityContext;

import java.util.LinkedHashMap;
import java.util.Map;

public final class ReserveInventoryActivityImpl implements ReserveInventoryActivity {

    @Override
    public Map<String, Object> reserve(Map<String, Object> request) {
        ActivityContext.current().heartbeat(Map.of("step", "reserving-inventory"));
        ValidateOrderActivityImpl.sleep();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("step", "reserve-inventory");
        result.put("orderId", request == null ? null : request.get("orderId"));
        result.put("reserved", true);
        return result;
    }
}
