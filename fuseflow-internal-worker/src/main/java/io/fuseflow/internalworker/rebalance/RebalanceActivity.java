package io.fuseflow.internalworker.rebalance;

import io.fuseflow.sdk.annotation.ActivityInterface;
import io.fuseflow.sdk.annotation.ActivityMethod;

import java.util.Map;

/**
 * Computes target ownership and releases misplaced or excess shards/partitions within limits.
 */
@ActivityInterface
public interface RebalanceActivity {

    @ActivityMethod
    Map<String, Object> rebalance(Map<String, Object> input);
}
