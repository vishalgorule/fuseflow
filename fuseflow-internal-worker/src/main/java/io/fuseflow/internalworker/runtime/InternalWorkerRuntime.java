package io.fuseflow.internalworker.runtime;

import io.fuseflow.internalworker.rebalance.RebalanceActivityImpl;
import io.fuseflow.internalworker.rebalance.RebalanceCoordinatorWorkflowImpl;
import io.fuseflow.internalworker.schedule.ScheduleFireActivityImpl;
import io.fuseflow.internalworker.schedule.ScheduleStateActivityImpl;
import io.fuseflow.internalworker.schedule.ScheduleWorkflowImpl;
import io.fuseflow.persistence.spi.ExecutionStore;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.sdk.worker.Worker;

import java.time.Clock;

/**
 * Builds and runs the SDK worker that hosts system workflows and their activities.
 */
public final class InternalWorkerRuntime implements AutoCloseable {

    private final Worker worker;
    private volatile boolean started;

    public InternalWorkerRuntime(
            InternalWorkerClient client,
            MetadataStore metadataStore,
            ExecutionStore executionStore,
            TaskStore taskStore,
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
                        .addActivity(new ScheduleStateActivityImpl(metadataStore, clock))
                        .addActivity(new ScheduleFireActivityImpl(client, metadataStore, clock, identity))
                        .addActivity(
                                new RebalanceActivityImpl(
                                        metadataStore, executionStore, taskStore, clock))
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
