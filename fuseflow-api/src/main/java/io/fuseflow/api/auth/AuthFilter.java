package io.fuseflow.api.auth;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.api.metrics.ApiMetrics;
import io.fuseflow.api.metrics.TraceContext;
import io.fuseflow.contracts.json.Json;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Authenticates REST callers, enforces role/scope/namespace permissions, checks request limits,
 * and adds a request ID for logs and error responses.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class AuthFilter extends OncePerRequestFilter {

    private static final long MAX_REQUEST_BYTES = 4L * 1024 * 1024;

    private final AuthService authService;
    private final AuthEnforcer enforcer;
    private final ApiMetrics metrics;

    public AuthFilter(AuthService authService, AuthEnforcer enforcer, ApiMetrics metrics) {
        this.authService = authService;
        this.enforcer = enforcer;
        this.metrics = metrics;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String requestId = request.getHeader("X-Request-Id");
        if (requestId == null || requestId.isBlank()) {
            requestId = UUID.randomUUID().toString();
        }
        MDC.put("requestId", requestId);
        String traceparent = request.getHeader("traceparent");
        TraceContext.set(traceparent);
        String traceId = TraceContext.traceId(traceparent);
        if (traceId != null) {
            MDC.put("traceId", traceId);
        }
        response.setHeader("X-Request-Id", requestId);
        String namespace = namespaceFromPath(request.getRequestURI());
        try {
            if (request.getContentLengthLong() > MAX_REQUEST_BYTES) {
                writeError(response, requestId, Code.INVALID_ARGUMENT, "Request body exceeds 4 MB", 413);
                metrics.request(namespace, "rest", request.getMethod(), 413);
                metrics.authFailure("request_too_large");
                return;
            }
            String path = request.getRequestURI();
            String method = request.getMethod();
            AuthPrincipal principal = null;
            if (enforcer.enabled() && isAuthenticatedPath(path) && !isPublicPath(path)) {
                String header = bearerHeader(request);
                if (header != null && !header.isBlank()) {
                    principal = authService.authenticateBearer(header);
                } else {
                    enforcer.requireAuthenticated();
                }
                if (principal != null) {
                    AuthContext.set(principal);
                }
                enforce(path, method);
            }
            chain.doFilter(request, response);
            metrics.request(namespace, "rest", method, response.getStatus());
        } catch (HistoryException e) {
            int status = statusFor(e.code());
            writeError(response, requestId, e.code(), e.getMessage(), status);
            metrics.request(namespace, "rest", request.getMethod(), status);
            if (e.code() == Code.RESOURCE_EXHAUSTED) {
                metrics.throttled(namespace, "rest");
            }
            if (e.code() == Code.UNAUTHENTICATED || e.code() == Code.PERMISSION_DENIED) {
                metrics.authFailure(e.code().name());
            }
        } finally {
            AuthContext.clear();
            TraceContext.clear();
            MDC.remove("requestId");
            MDC.remove("traceId");
        }
    }

    private void enforce(String path, String method) {
        if (!enforcer.enabled()) {
            return;
        }
        if (path.startsWith("/v1/auth/me")) {
            enforcer.requireAuthenticated();
            return;
        }
        if (path.startsWith("/v1/admin/")) {
            enforcer.requireAdmin();
            return;
        }
        String namespace = namespaceFromPath(path);
        if (namespace == null) {
            return;
        }
        if (path.startsWith("/v1/namespaces/" + namespace + "/worker")) {
            enforcer.requireWorker(namespace);
            return;
        }
        if (path.startsWith("/v1/namespaces/" + namespace + "/task-queues")) {
            if ("GET".equalsIgnoreCase(method)) {
                String queuesPrefix = "/v1/namespaces/" + namespace + "/task-queues";
                String tail = path.substring(queuesPrefix.length());
                if (tail.isEmpty()
                        || "/".equals(tail)
                        || tail.endsWith("/versioning-rules")) {
                    enforcer.requireRead(namespace);
                } else {
                    enforcer.requireQueueRead(namespace);
                }
            } else {
                enforcer.requireWrite(namespace);
            }
            return;
        }
        if ("POST".equalsIgnoreCase(method) && path.endsWith("/query")) {
            enforcer.requireRead(namespace);
        } else if ("GET".equalsIgnoreCase(method)) {
            enforcer.requireRead(namespace);
        } else {
            enforcer.requireWrite(namespace);
        }
    }

    private static boolean isAuthenticatedPath(String path) {
        return path.startsWith("/v1/");
    }

    private static boolean isPublicPath(String path) {
        return path.equals("/v1/auth/login")
                || path.equals("/v1/auth/refresh")
                || path.equals("/v1/auth/logout");
    }

    private static String bearerHeader(HttpServletRequest request) {
        String authorization = request.getHeader("Authorization");
        if (authorization == null || authorization.isBlank()) {
            return request.getHeader("X-API-Key");
        }
        return authorization;
    }

    private static String namespaceFromPath(String path) {
        String prefix = "/v1/namespaces/";
        if (!path.startsWith(prefix)) {
            return null;
        }
        String rest = path.substring(prefix.length());
        int slash = rest.indexOf('/');
        String namespace = slash < 0 ? rest : rest.substring(0, slash);
        return namespace.isBlank() ? null : namespace;
    }

    private void writeError(
            HttpServletResponse response,
            String requestId,
            Code code,
            String message,
            int status)
            throws IOException {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code.name());
        body.put("message", message == null ? code.name() : message);
        body.put("requestId", requestId);
        body.put("details", Map.of());
        response.setStatus(status);
        response.setContentType("application/json");
        if (code == Code.RESOURCE_EXHAUSTED) {
            response.setHeader("Retry-After", "1");
        }
        response.getWriter().write(Json.write(body));
    }

    private static int statusFor(Code code) {
        return switch (code) {
            case INVALID_ARGUMENT -> 400;
            case UNAUTHENTICATED -> 401;
            case PERMISSION_DENIED -> 403;
            case NOT_FOUND -> 404;
            case ALREADY_EXISTS -> 409;
            case FAILED_PRECONDITION -> 412;
            case RESOURCE_EXHAUSTED -> 429;
            case DEADLINE_EXCEEDED -> 504;
            case UNAVAILABLE, OWNER_MISMATCH -> 503;
            case NONDETERMINISTIC -> 409;
            case UNIMPLEMENTED -> 501;
        };
    }
}
