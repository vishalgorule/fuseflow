package io.fuseflow.internalworker.runtime;

import io.fuseflow.internalworker.rebalance.RebalanceActivityImpl;
import io.fuseflow.internalworker.rebalance.RebalanceCoordinatorWorkflowImpl;
import io.fuseflow.internalworker.schedule.ScheduleFireActivityImpl;
import io.fuseflow.internalworker.schedule.ScheduleStateActivityImpl;
import io.fuseflow.internalworker.schedule.ScheduleWorkflowImpl;
import io.fuseflow.sdk.worker.Worker;

import java.time.Clock;

/**
 * Builds and runs the SDK worker that hosts system workflows and their activities. The worker is
 * stateless: all state and workflow calls go through API, history, and matching gRPC services.
 */
public final class InternalWorkerRuntime implements AutoCloseable {

    private final Worker worker;
    private volatile boolean started;

    public InternalWorkerRuntime(
            InternalWorkerClient client,
            BackendAdminClient adminClient,
            Clock clock,
            String identity) {
        this.worker =
                Worker.newBuilder()
                        .channel(client.channel())
                        .namespace("fuseflow-system")
                        .taskQueue("fuseflow-system")
                        .identity(identity)
                        .addWorkflow(ScheduleWorkflowImpl.class)
                        .addWorkflow(RebalanceCoordinatorWorkflowImpl.class)
                        .addActivity(new ScheduleStateActivityImpl(client, clock))
                        .addActivity(new ScheduleFireActivityImpl(client, clock, identity))
                        .addActivity(new RebalanceActivityImpl(adminClient))
                        .build();
    }

    public synchronized void start() {
        if (started) {
            return;
        }
        started = true;
        worker.start();
    }

    @Override
    public synchronized void close() {
        if (!started) {
            return;
        }
        started = false;
        worker.close();
    }
}
