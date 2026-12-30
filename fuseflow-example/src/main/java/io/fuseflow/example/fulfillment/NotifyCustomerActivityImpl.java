package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.worker.ActivityContext;

import java.util.LinkedHashMap;
import java.util.Map;

public final class NotifyCustomerActivityImpl implements NotifyCustomerActivity {

    @Override
    public Map<String, Object> notifyCustomer(Map<String, Object> request) {
        ActivityContext.current().heartbeat(Map.of("step", "notifying-customer"));
        ValidateOrderActivityImpl.sleep();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("step", "notify-customer");
        result.put("orderId", request == null ? null : request.get("orderId"));
        result.put("notified", true);
        return result;
    }
}
