package io.fuseflow.example.order;

import io.fuseflow.sdk.worker.ActivityContext;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Example payment activity implementation. It records heartbeat progress and returns a result.
 */
public final class PaymentActivityImpl implements PaymentActivity {

    @Override
    public Map<String, Object> charge(Map<String, Object> request) {
        Object orderId = request == null ? null : request.get("orderId");
        Object amount = request == null ? null : request.get("amount");
        ActivityContext.current().heartbeat(Map.of("step", "charging"));
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("charged", true);
        result.put("orderId", orderId);
        result.put("amount", amount);
        result.put("transactionId", "tx-" + orderId);
        return result;
    }
}
