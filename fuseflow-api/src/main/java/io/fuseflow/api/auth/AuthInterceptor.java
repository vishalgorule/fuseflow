package io.fuseflow.api.auth;

import io.fuseflow.api.metrics.ApiMetrics;
import io.fuseflow.api.metrics.TraceContext;
import io.fuseflow.contracts.error.HistoryException;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;

/**
 * gRPC bearer authentication for client and worker calls. Internal service calls and health
 * checks are outside the public API auth boundary.
 */
@Component
@GlobalServerInterceptor
public class AuthInterceptor implements ServerInterceptor {

    private static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> X_API_KEY =
            Metadata.Key.of("x-api-key", Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> TRACEPARENT =
            Metadata.Key.of("traceparent", Metadata.ASCII_STRING_MARSHALLER);

    private final AuthService authService;
    private final ApiMetrics metrics;

    public AuthInterceptor(AuthService authService, ApiMetrics metrics) {
        this.authService = authService;
        this.metrics = metrics;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call,
            Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        String method = call.getMethodDescriptor().getFullMethodName();
        if (!authService.authEnabled() || skipAuth(method)) {
            return next.startCall(call, headers);
        }
        AuthPrincipal principal;
        try {
            String token = headers.get(AUTHORIZATION);
            if (token == null || token.isBlank()) {
                token = headers.get(X_API_KEY);
            }
            principal = authService.authenticateBearer(token);
        } catch (HistoryException e) {
            Status status = toStatus(e);
            metrics.request("cluster", "grpc", method, status.getCode().value());
            if (e.code() == HistoryException.Code.RESOURCE_EXHAUSTED) {
                metrics.throttled("cluster", "grpc");
            } else {
                metrics.authFailure(e.code().name());
            }
            call.close(status, new Metadata());
            return new ServerCall.Listener<>() {
            };
        } catch (RuntimeException e) {
            call.close(Status.INTERNAL.withDescription("Authentication failed"), new Metadata());
            return new ServerCall.Listener<>() {
            };
        }
        String traceparent = headers.get(TRACEPARENT);
        String namespace = principalNamespace(principal);
        ServerCall<ReqT, RespT> recordingCall =
                new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
                    @Override
                    public void close(Status status, Metadata trailers) {
                        metrics.request(namespace, "grpc", method, status.getCode().value());
                        if (status.getCode() == Status.Code.RESOURCE_EXHAUSTED) {
                            metrics.throttled(namespace, "grpc");
                        } else if (status.getCode() == Status.Code.UNAUTHENTICATED
                                || status.getCode() == Status.Code.PERMISSION_DENIED) {
                            metrics.authFailure(status.getCode().name());
                        }
                        super.close(status, trailers);
                    }
                };
        ServerCall.Listener<ReqT> delegate = next.startCall(recordingCall, headers);
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
            @Override
            public void onMessage(ReqT message) {
                withContext(() -> super.onMessage(message));
            }

            @Override
            public void onHalfClose() {
                withContext(super::onHalfClose);
            }

            @Override
            public void onReady() {
                withContext(super::onReady);
            }

            @Override
            public void onComplete() {
                AuthContext.clear();
                super.onComplete();
            }

            @Override
            public void onCancel() {
                AuthContext.clear();
                super.onCancel();
            }

            private void withContext(Runnable action) {
                AuthContext.set(principal);
                TraceContext.set(traceparent);
                try {
                    action.run();
                } finally {
                    AuthContext.clear();
                    TraceContext.clear();
                }
            }
        };
    }

    private static String principalNamespace(AuthPrincipal principal) {
        if (principal == null) {
            return "cluster";
        }
        if (principal.isAdmin()) {
            return "cluster";
        }
        return principal.namespaces().stream().sorted().findFirst().orElse("cluster");
    }

    private static boolean skipAuth(String method) {
        return method.startsWith("grpc.health.")
                || method.startsWith("grpc.reflection.")
                || method.startsWith("io.fuseflow.internal.v1.InternalApiService/");
    }

    private static Status toStatus(HistoryException e) {
        String message = e.getMessage() == null ? e.code().name() : e.getMessage();
        return switch (e.code()) {
            case UNAUTHENTICATED -> Status.UNAUTHENTICATED.withDescription(message);
            case PERMISSION_DENIED -> Status.PERMISSION_DENIED.withDescription(message);
            case RESOURCE_EXHAUSTED -> Status.RESOURCE_EXHAUSTED.withDescription(message);
            case INVALID_ARGUMENT -> Status.INVALID_ARGUMENT.withDescription(message);
            case NOT_FOUND -> Status.NOT_FOUND.withDescription(message);
            case ALREADY_EXISTS -> Status.ALREADY_EXISTS.withDescription(message);
            case FAILED_PRECONDITION -> Status.FAILED_PRECONDITION.withDescription(message);
            case DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED.withDescription(message);
            case UNAVAILABLE, OWNER_MISMATCH -> Status.UNAVAILABLE.withDescription(message);
            case NONDETERMINISTIC -> Status.FAILED_PRECONDITION.withDescription(message);
            case UNIMPLEMENTED -> Status.UNIMPLEMENTED.withDescription(message);
        };
    }
}
