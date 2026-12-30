package io.fuseflow.example.fulfillment;

import io.fuseflow.example.order.PaymentActivity;
import io.fuseflow.sdk.workflow.WorkflowContext;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Example order fulfillment workflow that runs five activities in sequence.
 */
public final class OrderFulfillmentWorkflowImpl implements OrderFulfillmentWorkflow {

    private String status = "starting";

    @Override
    public Map<String, Object> run(Map<String, Object> request) {
        WorkflowContext context = WorkflowContext.current();
        String orderId = request == null ? "order-1" : String.valueOf(request.get("orderId"));
        Object amount = request == null ? null : request.get("amount");
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("orderId", orderId);
        input.put("amount", amount);

        List<Object> results = new ArrayList<>();

        status = "validating-order";
        results.add(context.executeActivity(ValidateOrderActivity.class, input));

        status = "reserving-inventory";
        results.add(context.executeActivity(ReserveInventoryActivity.class, input));

        status = "charging-payment";
        results.add(context.executeActivity(PaymentActivity.class, input));

        status = "shipping-order";
        results.add(context.executeActivity(ShipOrderActivity.class, input));

        status = "notifying-customer";
        results.add(context.executeActivity(NotifyCustomerActivity.class, input));

        status = "completed";
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("orderId", orderId);
        result.put("activities", results);
        return result;
    }

    @Override
    public String status() {
        return status;
    }
}
