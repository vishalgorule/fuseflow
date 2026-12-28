package io.fuseflow.example.load;

import io.fuseflow.sdk.annotation.QueryMethod;
import io.fuseflow.sdk.annotation.SignalMethod;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;

import java.util.Map;

/**
 * Example workflow for the mixed local load test: run sequential activities, wait for a signal,
 * then return a summary.
 */
@WorkflowInterface
public interface LoadWorkflow {

    @WorkflowMethod
    Map<String, Object> run(Map<String, Object> input);

    @QueryMethod
    String status();

    @SignalMethod
    void go(Map<String, Object> input);
}
