package io.fuseflow.matching.grpc;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;

/**
 * Marks calls that were already forwarded by another matching node so they are not forwarded
 * again.
 */
@Component
@GlobalServerInterceptor
public class ForwardedServerInterceptor implements ServerInterceptor {

    static final Context.Key<Boolean> FORWARDED = Context.key("fuseflow-forwarded");

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call,
            Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        if ("1".equals(headers.get(MatchingPeerClient.FORWARDED_HEADER))) {
            Context context = Context.current().withValue(FORWARDED, true);
            return Contexts.interceptCall(context, call, headers, next);
        }
        return next.startCall(call, headers);
    }
}
