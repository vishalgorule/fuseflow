import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Mixed-workload local test: starts workflows, worker activities run, clients query, send signals,
 * and read execution status until completion.
 *
 * <p>Usage: java scripts/MixedLoad.java [baseUrl] [namespace] [workflows] [concurrency] [steps]
 * [workflowTimeoutSeconds]
 */
public final class MixedLoad {

    private static final ExecutorService HTTP_EXECUTOR =
            Executors.newFixedThreadPool(
                    64,
                    runnable -> {
                        Thread thread = new Thread(runnable, "mixed-load-http");
                        thread.setDaemon(true);
                        return thread;
                    });

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .executor(HTTP_EXECUTOR)
            .build();

    public static void main(String[] args) throws Exception {
        String baseUrl = args.length > 0 ? args[0] : "http://localhost:8080";
        String namespace = args.length > 1 ? args[1] : "mixed-load";
        int workflows = args.length > 2 ? Integer.parseInt(args[2]) : 200;
        int concurrency = args.length > 3 ? Integer.parseInt(args[3]) : 32;
        int steps = args.length > 4 ? Integer.parseInt(args[4]) : 5;
        int timeoutSeconds = args.length > 5 ? Integer.parseInt(args[5]) : 60;

        ensureNamespace(baseUrl, namespace);
        registerSearchAttribute(baseUrl, namespace, "LoadStatus");

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        String runId = UUID.randomUUID().toString().substring(0, 8);
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        ConcurrentLinkedQueue<Long> startMicros = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<Long> queryMicros = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<Long> signalMicros = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<Long> describeMicros = new ConcurrentLinkedQueue<>();
        AtomicReference<String> sampleWorkflow = new AtomicReference<>();

        List<Callable<Void>> tasks = new ArrayList<>(workflows);
        for (int i = 0; i < workflows; i++) {
            int index = i;
            tasks.add(
                    () -> {
                        String workflowId = "mixed-" + runId + "-" + index;
                        try {
                            long start = System.nanoTime();
                            int status = post(
                                    baseUrl,
                                    "/v1/namespaces/" + namespace + "/executions",
                                    "{\"workflowId\":\""
                                            + workflowId
                                            + "\",\"workflowType\":\"LoadWorkflow\","
                                            + "\"taskQueue\":\"orders\","
                                            + "\"requestId\":\"req-"
                                            + workflowId
                                            + "\",\"input\":{\"steps\":"
                                            + steps
                                            + "}}");
                            record(startMicros, start, status);
                            if (status != 200) {
                                failed.incrementAndGet();
                                return null;
                            }
                            long signal = System.nanoTime();
                            int signalStatus =
                                    post(
                                            baseUrl,
                                            "/v1/namespaces/"
                                                    + namespace
                                                    + "/executions/"
                                                    + workflowId
                                                    + "/signal",
                                            "{\"signalName\":\"go\",\"input\":{\"approvedBy\":\"mixed-load\"}}");
                            record(signalMicros, signal, signalStatus);
                            if (signalStatus != 200) {
                                failed.incrementAndGet();
                                return null;
                            }
                            long deadline =
                                    System.nanoTime() + Duration.ofSeconds(timeoutSeconds).toNanos();
                            boolean done = false;
                            while (System.nanoTime() < deadline) {
                                long describe = System.nanoTime();
                                Response describeResponse =
                                        get(
                                                baseUrl,
                                                "/v1/namespaces/"
                                                        + namespace
                                                        + "/executions/"
                                                        + workflowId);
                                record(describeMicros, describe, describeResponse.status());
                                if (describeResponse.status() == 200
                                        && describeResponse.body().contains("\"status\":\"COMPLETED\"")) {
                                    done = true;
                                    break;
                                }
                                Thread.sleep(100);
                            }
                            if (!done) {
                                failed.incrementAndGet();
                                return null;
                            }
                            long query = System.nanoTime();
                            Response queryResponse =
                                    postResponse(
                                            baseUrl,
                                            "/v1/namespaces/"
                                                    + namespace
                                                    + "/executions/"
                                                    + workflowId
                                                    + "/query",
                                            "{\"queryType\":\"status\",\"consistency\":\"STRONG\"}");
                            record(queryMicros, query, queryResponse.status());
                            if (queryResponse.status() != 200
                                    || !queryResponse.body().contains("\"result\":\"completed\"")) {
                                failed.incrementAndGet();
                                return null;
                            }
                            completed.incrementAndGet();
                            sampleWorkflow.compareAndSet(null, workflowId);
                        } catch (Exception e) {
                            failed.incrementAndGet();
                        }
                        return null;
                    });
        }

        long startedAt = System.nanoTime();
        List<Future<Void>> futures = pool.invokeAll(tasks);
        long elapsedNanos = System.nanoTime() - startedAt;
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
        for (Future<Void> future : futures) {
            try {
                future.get();
            } catch (Exception e) {
                failed.incrementAndGet();
            }
        }

        double seconds = elapsedNanos / 1_000_000_000.0;
        int done = completed.get();
        String sample = sampleWorkflow.get();
        int sampleEvents = sample == null ? 0 : sampleHistoryEvents(baseUrl, namespace, sample);
        boolean visibility = visibilityFound(baseUrl, namespace, sample);

        System.out.printf(
                "workload=LoadWorkflow steps=%d concurrency=%d workflows=%d completed=%d "
                        + "errors=%d duration_s=%.3f workflows_per_s=%.1f "
                        + "activity_completions_per_s=%.1f estimated_events_per_s=%.1f%n",
                steps,
                concurrency,
                workflows,
                done,
                failed.get(),
                seconds,
                done / Math.max(seconds, 0.000001),
                (done * steps) / Math.max(seconds, 0.000001),
                (done * sampleEvents) / Math.max(seconds, 0.000001));
        printOp("start", startMicros, done);
        printOp("query", queryMicros, done);
        printOp("signal", signalMicros, done);
        printOp("describe", describeMicros, done);
        System.out.printf(
                "sample_history_events=%d visibility_ready=%s%n", sampleEvents, visibility);
    }

    private static void printOp(String name, ConcurrentLinkedQueue<Long> micros, int completed) {
        List<Long> list = new ArrayList<>(micros);
        Collections.sort(list);
        System.out.printf(
                "op=%s calls=%d per_workflow=%.1f p50_ms=%.2f p95_ms=%.2f p99_ms=%.2f%n",
                name,
                list.size(),
                completed == 0 ? 0.0 : (double) list.size() / completed,
                percentileMillis(list, 0.50),
                percentileMillis(list, 0.95),
                percentileMillis(list, 0.99));
    }

    private static void record(ConcurrentLinkedQueue<Long> target, long startNanos, int status) {
        target.add((System.nanoTime() - startNanos) / 1000);
    }

    private static void ensureNamespace(String baseUrl, String namespace) throws Exception {
        String body = "{\"name\":\"" + escape(namespace) + "\",\"retentionDays\":1,"
                + "\"apiRateLimitRps\":100000,\"taskQueueRateLimitOps\":100000}";
        int status =
                post(
                        baseUrl,
                        "/v1/admin/namespaces",
                        body);
        if (status != 200 && status != 201 && status != 409) {
            throw new IllegalStateException("Namespace setup failed with status " + status);
        }
    }

    private static void registerSearchAttribute(String baseUrl, String namespace, String name)
            throws Exception {
        int status =
                post(
                        baseUrl,
                        "/v1/namespaces/" + namespace + "/search-attributes",
                        "{\"name\":\"" + escape(name) + "\",\"type\":\"keyword\"}");
        if (status != 200 && status != 201 && status != 409) {
            throw new IllegalStateException("Search attribute setup failed with status " + status);
        }
    }

    private static int post(String baseUrl, String path, String body) throws Exception {
        return postResponse(baseUrl, path, body).status();
    }

    private static Response postResponse(String baseUrl, String path, String body)
            throws Exception {
        HttpRequest request = withAuth(HttpRequest.newBuilder(URI.create(baseUrl + path)))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body());
    }

    private static Response get(String baseUrl, String path) throws Exception {
        HttpRequest request = withAuth(HttpRequest.newBuilder(URI.create(baseUrl + path)))
                .timeout(Duration.ofSeconds(30))
                .GET()
                .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body());
    }

    private static int sampleHistoryEvents(String baseUrl, String namespace, String workflowId)
            throws Exception {
        Response history = get(baseUrl, "/v1/namespaces/" + namespace + "/executions/" + workflowId + "/history");
        if (history.status() != 200) {
            return 0;
        }
        String body = history.body();
        int count = 0;
        int at = 0;
        while ((at = body.indexOf("\"eventType\"", at)) >= 0) {
            count++;
            at += 11;
        }
        return count;
    }

    private static boolean visibilityFound(String baseUrl, String namespace, String workflowId)
            throws Exception {
        if (workflowId == null) {
            return false;
        }
        String query = URLEncoder.encode("LoadStatus = 'awaiting-signal'", StandardCharsets.UTF_8);
        Response response =
                get(baseUrl, "/v1/namespaces/" + namespace + "/executions?query=" + query + "&pageSize=200");
        if (response.status() != 200) {
            return false;
        }
        String body = response.body();
        return body.contains("\"" + workflowId + "\"");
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

    private record Response(int status, String body) {
    }
}
