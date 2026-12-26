package io.fuseflow.example.order;

import io.fuseflow.sdk.worker.Worker;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;

/**
 * Example worker process for the order workflow. It reads connection settings from environment
 * variables and polls until the process receives a stop signal.
 */
public final class OrderWorkerApp {

    private OrderWorkerApp() {
    }

    public static void main(String[] args) throws InterruptedException {
        String endpoint = env("FUSEFLOW_ENDPOINT", "localhost:9090");
        String namespace = env("FUSEFLOW_NAMESPACE", "orders");
        String taskQueue = env("FUSEFLOW_TASK_QUEUE", "orders");
        String identity = env("FUSEFLOW_WORKER_IDENTITY", "order-worker-1");
        Worker worker =
                Worker.newBuilder()
                        .endpoint(endpoint)
                        .namespace(namespace)
                        .taskQueue(taskQueue)
                        .identity(identity)
                        .stickyScheduleToStartTimeout(Duration.ofSeconds(5))
                        .maxWorkflowTaskConcurrency(4)
                        .maxActivityConcurrency(8)
                        .activityPollers(4)
                        .maxCachedWorkflows(64)
                        .shutdownTimeout(Duration.ofSeconds(5))
                        .addWorkflow(OrderWorkflowImpl.class)
                        .addActivity(PaymentActivityImpl.class)
                        .build();
        worker.start();
        Runtime.getRuntime()
                .addShutdownHook(new Thread(worker::shutdown, "order-worker-shutdown"));
        System.out.println(
                "FUSEFLOW_WORKER_READY endpoint="
                        + endpoint
                        + " namespace="
                        + namespace
                        + " taskQueue="
                        + taskQueue);
        System.out.flush();
        new CountDownLatch(1).await();
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
