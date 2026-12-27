package io.fuseflow.internalworker.rebalance;

import io.fuseflow.sdk.annotation.QueryMethod;
import io.fuseflow.sdk.annotation.WorkflowInterface;
import io.fuseflow.sdk.annotation.WorkflowMethod;

import java.util.Map;

/**
 * Periodic rebalance coordinator for history shards and matching partitions.
 */
@WorkflowInterface
public interface RebalanceCoordinatorWorkflow {

    @WorkflowMethod
    void run(Map<String, Object> input);

    @QueryMethod
    Map<String, Object> status();
}
