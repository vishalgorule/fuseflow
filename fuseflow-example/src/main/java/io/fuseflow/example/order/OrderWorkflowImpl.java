package io.fuseflow.example.order;

import io.fuseflow.sdk.workflow.WorkflowContext;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Example order workflow implementation.
 */
public final class OrderWorkflowImpl implements OrderWorkflow {

    private String status = "starting";
    private String orderId;
    private Object charge;
    private String approvedBy;

    @Override
    public Map<String, Object> run(Map<String, Object> request) {
        WorkflowContext context = WorkflowContext.current();
        orderId = String.valueOf(request.get("orderId"));
        Object amount = request.get("amount");
        status = "charging";
        Map<String, Object> paymentInput = new LinkedHashMap<>();
        paymentInput.put("orderId", orderId);
        paymentInput.put("amount", amount);
        charge = context.executeActivity(PaymentActivity.class, paymentInput);
        context.upsertSearchAttributes(Map.of("OrderStatus", "awaiting-approval"));
        status = "awaiting-approval";
        context.awaitSignal("approve");
        status = "completed";
        return summary();
    }

    @Override
    public String status() {
        return status;
    }

    @Override
    public Map<String, Object> summary() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("orderId", orderId);
        result.put("charge", charge);
        result.put("approvedBy", approvedBy);
        return result;
    }

    @Override
    public void approve(Map<String, Object> input) {
        Object actor = input == null ? null : input.get("approvedBy");
        if (actor != null) {
            approvedBy = String.valueOf(actor);
        }
    }
}
