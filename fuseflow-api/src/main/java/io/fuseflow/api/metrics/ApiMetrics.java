package io.fuseflow.api.metrics;

import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.stereotype.Component;

/**
 * API counters exposed through the actuator metrics endpoint.
 */
@Component
public class ApiMetrics {

    private final MeterRegistry registry;

    public ApiMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public void request(String namespace, String protocol, String type, int status) {
        registry.counter(
                        "fuseflow.api.requests",
                        "namespace", safe(namespace),
                        "protocol", safe(protocol),
                        "type", safe(type),
                        "status", Integer.toString(status))
                .increment();
    }

    public void throttled(String namespace, String protocol) {
        registry.counter(
                        "fuseflow.api.throttled_requests",
                        "namespace", safe(namespace),
                        "protocol", safe(protocol))
                .increment();
    }

    public void authFailure(String reason) {
        registry.counter("fuseflow.api.auth_failures", "reason", safe(reason)).increment();
    }

    private static String safe(String value) {
        return value == null || value.isBlank() ? "unknown" : value;
    }
}
