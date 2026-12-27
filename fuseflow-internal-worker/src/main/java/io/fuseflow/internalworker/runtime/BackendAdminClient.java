package io.fuseflow.internalworker.runtime;

import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.rpc.HistoryCalls;
import io.fuseflow.contracts.rpc.InternalRpc;
import io.fuseflow.contracts.rpc.MatchingCalls;
import io.fuseflow.internal.v1.HistoryServiceGrpc;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.internal.v1.MatchingServiceGrpc;

import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Calls the history and matching admin RPCs. The internal worker owns no store connection; it
 * asks each stateful service to release its misplaced leases.
 */
public final class BackendAdminClient implements AutoCloseable {

    private static final long RPC_DEADLINE_SECONDS = 20;

    private final ManagedChannel historyChannel;
    private final ManagedChannel matchingChannel;
    private final HistoryServiceGrpc.HistoryServiceBlockingStub historyStub;
    private final MatchingServiceGrpc.MatchingServiceBlockingStub matchingStub;

    private BackendAdminClient(
            ManagedChannel historyChannel, ManagedChannel matchingChannel) {
        this.historyChannel = historyChannel;
        this.matchingChannel = matchingChannel;
        this.historyStub = HistoryServiceGrpc.newBlockingStub(historyChannel);
        this.matchingStub = MatchingServiceGrpc.newBlockingStub(matchingChannel);
    }

    public static BackendAdminClient connect(
            String historyEndpoint, String matchingEndpoint) {
        ManagedChannel history =
                NettyChannelBuilder.forTarget(historyEndpoint).usePlaintext().build();
        ManagedChannel matching =
                NettyChannelBuilder.forTarget(matchingEndpoint).usePlaintext().build();
        return new BackendAdminClient(history, matching);
    }

    public static BackendAdminClient inProcess(
            String historyServerName, String matchingServerName) {
        ManagedChannel history =
                InProcessChannelBuilder.forName(historyServerName).directExecutor().build();
        ManagedChannel matching =
                InProcessChannelBuilder.forName(matchingServerName).directExecutor().build();
        return new BackendAdminClient(history, matching);
    }

    public Map<String, Object> rebalance(Map<String, Object> input) {
        Map<String, Object> historyResult = rebalanceHistory(input);
        Map<String, Object> matchingResult = rebalanceMatching(input);
        Map<String, Object> result = new LinkedHashMap<>();
        Object now = historyResult.get("nowEpochMs");
        if (now == null) {
            now = matchingResult.get("nowEpochMs");
        }
        if (now != null) {
            result.put("nowEpochMs", now);
        }
        result.put("releasedShards", historyResult.getOrDefault("releasedShards", 0));
        result.put("liveHistoryNodes", historyResult.getOrDefault("liveHistoryNodes", 0));
        result.put(
                "releasedPartitions", matchingResult.getOrDefault("releasedPartitions", 0));
        result.put("liveMatchingNodes", matchingResult.getOrDefault("liveMatchingNodes", 0));
        return result;
    }

    private Map<String, Object> rebalanceHistory(Map<String, Object> input) {
        try {
            InternalCallResponse response =
                    historyStub
                            .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                            .call(
                                    InternalRpc.request(
                                            "rebalance",
                                            new HistoryCalls.Rebalance(input)));
            HistoryCalls.RebalanceResult result =
                    InternalRpc.decode(response, HistoryCalls.RebalanceResult.class);
            return result == null || result.result() == null ? Map.of() : result.result();
        } catch (StatusRuntimeException e) {
            return Map.of("releasedShards", 0, "liveHistoryNodes", 0);
        }
    }

    private Map<String, Object> rebalanceMatching(Map<String, Object> input) {
        try {
            InternalCallResponse response =
                    matchingStub
                            .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                            .call(
                                    InternalRpc.request(
                                            "rebalance",
                                            new MatchingCalls.Rebalance(input)));
            MatchingCalls.RebalanceResult result =
                    InternalRpc.decode(response, MatchingCalls.RebalanceResult.class);
            return result == null || result.result() == null ? Map.of() : result.result();
        } catch (StatusRuntimeException e) {
            return Map.of("releasedPartitions", 0, "liveMatchingNodes", 0);
        }
    }

    @Override
    public void close() {
        historyChannel.shutdownNow();
        matchingChannel.shutdownNow();
    }
}
