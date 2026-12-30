package io.fuseflow.example.fulfillment;

import io.fuseflow.sdk.annotation.QueryMethod;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;

import java.util.Map;

/**
 * Example multi-activity order fulfillment workflow.
 */
@WorkflowInterface
public interface OrderFulfillmentWorkflow {

    @WorkflowMethod
    Map<String, Object> run(Map<String, Object> request);

    @QueryMethod
    String status();
}
