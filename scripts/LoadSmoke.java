import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Small local REST start-rate and latency smoke test. This is not the M7 target load profile;
 * it measures one API/history/Postgres stack on the local host.
 *
 * <p>Usage: java scripts/LoadSmoke.java [baseUrl] [namespace] [requests] [concurrency]
 */
public final class LoadSmoke {

    public static void main(String[] args) throws Exception {
        String baseUrl = args.length > 0 ? args[0] : "http://localhost:8080";
        String namespace = args.length > 1 ? args[1] : "load-smoke";
        int requests = args.length > 2 ? Integer.parseInt(args[2]) : 2000;
        int concurrency = args.length > 3 ? Integer.parseInt(args[3]) : 32;

        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
        ensureNamespace(http, baseUrl, namespace);

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        List<Callable<Long>> tasks = new ArrayList<>(requests);
        String runId = UUID.randomUUID().toString().substring(0, 8);
        for (int i = 0; i < requests; i++) {
            int index = i;
            tasks.add(() -> startWorkflow(http, baseUrl, namespace, runId + "-" + index));
        }

        long startedAt = System.nanoTime();
        List<Future<Long>> futures = pool.invokeAll(tasks);
        long elapsedNanos = System.nanoTime() - startedAt;
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        List<Long> latenciesMicros = new ArrayList<>(requests);
        int errors = 0;
        List<String> errorSamples = new ArrayList<>();
        for (Future<Long> future : futures) {
            try {
                latenciesMicros.add(future.get());
            } catch (Exception e) {
                errors++;
                if (errorSamples.size() < 5) {
                    Throwable cause = e.getCause() != null ? e.getCause() : e;
                    errorSamples.add(cause.getMessage());
                }
            }
        }
        for (String sample : errorSamples) {
            System.out.println("error_sample=" + sample);
        }
        Collections.sort(latenciesMicros);
        double seconds = elapsedNanos / 1_000_000_000.0;
        double rate = latenciesMicros.size() / Math.max(seconds, 0.000001);
        System.out.printf(
                "requests=%d ok=%d errors=%d duration_s=%.3f throughput_rps=%.1f "
                        + "p50_ms=%.2f p95_ms=%.2f p99_ms=%.2f%n",
                requests,
                latenciesMicros.size(),
                errors,
                seconds,
                rate,
                percentileMillis(latenciesMicros, 0.50),
                percentileMillis(latenciesMicros, 0.95),
                percentileMillis(latenciesMicros, 0.99));
    }

    private static void ensureNamespace(HttpClient http, String baseUrl, String namespace)
            throws Exception {
        String body = "{\"name\":\"" + escape(namespace) + "\",\"retentionDays\":1,"
                + "\"apiRateLimitRps\":100000,\"taskQueueRateLimitOps\":100000}";
        HttpRequest request = withAuth(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/v1/admin/namespaces")))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200 && response.statusCode() != 201 && response.statusCode() != 409) {
            throw new IllegalStateException("Namespace setup failed: " + response.statusCode() + " " + response.body());
        }
    }

    private static long startWorkflow(HttpClient http, String baseUrl, String namespace, String id)
            throws Exception {
        String body = "{\"workflowId\":\"load-" + id + "\",\"workflowType\":\"LoadSmokeWorkflow\","
                + "\"taskQueue\":\"load-smoke\",\"requestId\":\"req-" + id + "\",\"input\":{\"value\":1}}";
        HttpRequest request = withAuth(
                        HttpRequest.newBuilder(
                                URI.create(baseUrl + "/v1/namespaces/" + namespace + "/executions")))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        long start = System.nanoTime();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        long latency = System.nanoTime() - start;
        if (response.statusCode() != 200) {
            throw new IllegalStateException("Start failed: " + response.statusCode() + " " + response.body());
        }
        return latency / 1000;
    }

    private static double percentileMillis(List<Long> sortedMicros, double percentile) {
        if (sortedMicros.isEmpty()) {
            return 0.0;
        }
        int index = (int) Math.ceil(percentile * sortedMicros.size()) - 1;
        index = Math.max(0, Math.min(sortedMicros.size() - 1, index));
        return sortedMicros.get(index) / 1000.0;
    }

    private static HttpRequest.Builder withAuth(HttpRequest.Builder builder) {
        String token = System.getenv("FUSEFLOW_API_TOKEN");
        if (token != null && !token.isBlank()) {
            builder.header("Authorization", "Bearer " + token.trim());
        }
        return builder;
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
