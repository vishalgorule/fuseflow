package io.fuseflow.internalworker.rebalance;

import io.fuseflow.internalworker.runtime.BackendAdminClient;

import java.util.Map;

/**
 * One rebalance pass. Talks to the history and matching admin RPCs; the worker has no store
 * connection.
 */
public final class RebalanceActivityImpl implements RebalanceActivity {

    private final BackendAdminClient adminClient;

    public RebalanceActivityImpl(BackendAdminClient adminClient) {
        this.adminClient = adminClient;
    }

    @Override
    public Map<String, Object> rebalance(Map<String, Object> input) {
        return adminClient.rebalance(input == null ? Map.of() : input);
    }
}
