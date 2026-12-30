package io.fuseflow.example.order;

import io.fuseflow.example.fulfillment.NotifyCustomerActivityImpl;
import io.fuseflow.example.fulfillment.OrderFulfillmentWorkflowImpl;
import io.fuseflow.example.fulfillment.ReserveInventoryActivityImpl;
import io.fuseflow.example.fulfillment.ShipOrderActivityImpl;
import io.fuseflow.example.fulfillment.ValidateOrderActivityImpl;
import io.fuseflow.example.load.LoadActivityImpl;
import io.fuseflow.example.load.LoadWorkflowImpl;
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
        String apiKey = env("FUSEFLOW_API_KEY", "");
        int workflowConcurrency = intEnv("FUSEFLOW_WORKER_MAX_WORKFLOW_CONCURRENCY", 8);
        int activityConcurrency = intEnv("FUSEFLOW_WORKER_MAX_ACTIVITY_CONCURRENCY", 32);
        int activityPollers = intEnv("FUSEFLOW_WORKER_ACTIVITY_POLLERS", 4);
        int maxCached = intEnv("FUSEFLOW_WORKER_MAX_CACHED_WORKFLOWS", 512);
        Worker worker =
                Worker.newBuilder()
                        .endpoint(endpoint)
                        .namespace(namespace)
                        .taskQueue(taskQueue)
                        .apiKey(apiKey)
                        .identity(identity)
                        .stickyScheduleToStartTimeout(Duration.ofSeconds(5))
                        .maxWorkflowTaskConcurrency(workflowConcurrency)
                        .maxActivityConcurrency(activityConcurrency)
                        .activityPollers(activityPollers)
                        .maxCachedWorkflows(maxCached)
                        .shutdownTimeout(Duration.ofSeconds(5))
                        .addWorkflow(OrderWorkflowImpl.class)
                        .addActivity(PaymentActivityImpl.class)
                        .addWorkflow(LoadWorkflowImpl.class)
                        .addActivity(LoadActivityImpl.class)
                        .addWorkflow(OrderFulfillmentWorkflowImpl.class)
                        .addActivity(ValidateOrderActivityImpl.class)
                        .addActivity(ReserveInventoryActivityImpl.class)
                        .addActivity(ShipOrderActivityImpl.class)
                        .addActivity(NotifyCustomerActivityImpl.class)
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

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
