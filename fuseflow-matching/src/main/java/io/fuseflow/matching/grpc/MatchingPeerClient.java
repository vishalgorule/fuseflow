package io.fuseflow.matching.grpc;

import io.fuseflow.internal.v1.InternalCallRequest;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.internal.v1.MatchingServiceGrpc;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import jakarta.annotation.PreDestroy;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Forwards matching calls to the node that owns the queue anchor partition. Channels are cached
 * per peer address and rebuilt after a transport failure.
 */
final class MatchingPeerClient {

    static final Metadata.Key<String> FORWARDED_HEADER =
            Metadata.Key.of("x-fuseflow-forwarded", Metadata.ASCII_STRING_MARSHALLER);

    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();

    InternalCallResponse forward(String address, InternalCallRequest request) {
        Metadata headers = new Metadata();
        headers.put(FORWARDED_HEADER, "1");
        for (int attempt = 0; attempt < 2; attempt++) {
            ManagedChannel channel = channels.computeIfAbsent(address, this::build);
            MatchingServiceGrpc.MatchingServiceBlockingStub stub =
                    MatchingServiceGrpc.newBlockingStub(channel)
                            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
            try {
                return stub.withDeadlineAfter(120, TimeUnit.SECONDS).call(request);
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.UNAVAILABLE && attempt == 0) {
                    evict(address, channel);
                    continue;
                }
                throw e;
            }
        }
        throw new IllegalStateException("Peer forward failed");
    }

    private ManagedChannel build(String address) {
        return NettyChannelBuilder.forTarget(address).usePlaintext().build();
    }

    private void evict(String address, ManagedChannel channel) {
        if (channels.remove(address, channel)) {
            channel.shutdownNow();
        }
    }

    @PreDestroy
    void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.clear();
    }
}
