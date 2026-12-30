package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.worker.ActivityContext;

import java.util.LinkedHashMap;
import java.util.Map;

public final class ShipOrderActivityImpl implements ShipOrderActivity {

    @Override
    public Map<String, Object> ship(Map<String, Object> request) {
        ActivityContext.current().heartbeat(Map.of("step", "shipping-order"));
        ValidateOrderActivityImpl.sleep();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("step", "ship-order");
        result.put("orderId", request == null ? null : request.get("orderId"));
        result.put("shipped", true);
        return result;
    }
}
