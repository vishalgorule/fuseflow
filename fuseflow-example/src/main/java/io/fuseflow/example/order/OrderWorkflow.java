package io.fuseflow.example.order;

import io.fuseflow.sdk.annotation.QueryMethod;
import io.fuseflow.sdk.annotation.SignalMethod;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;

import java.util.Map;

/**
 * Example order workflow: charge payment, wait for approval, and return a summary.
 */
@WorkflowInterface
public interface OrderWorkflow {

    @WorkflowMethod
    Map<String, Object> run(Map<String, Object> request);

    @QueryMethod
    String status();

    @QueryMethod
    Map<String, Object> summary();

    @SignalMethod
    void approve(Map<String, Object> input);
}
