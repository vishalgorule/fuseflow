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
 * {@link #close()} and {@link #start()} may be called repeatedly; each start builds a fresh worker.
 */
public final class InternalWorkerRuntime implements AutoCloseable {

    private final InternalWorkerClient client;
    private final BackendAdminClient adminClient;
    private final Clock clock;
    private final String identity;
    private Worker worker;
    private volatile boolean started;

    public InternalWorkerRuntime(
            InternalWorkerClient client,
            BackendAdminClient adminClient,
            Clock clock,
            String identity) {
        this.client = client;
        this.adminClient = adminClient;
        this.clock = clock;
        this.identity = identity;
    }

    public synchronized void start() {
        if (started) {
            return;
        }
        worker = buildWorker();
        worker.start();
        started = true;
    }

    public boolean isStarted() {
        return started;
    }

    @Override
    public synchronized void close() {
        if (!started) {
            return;
        }
        started = false;
        Worker active = worker;
        worker = null;
        if (active != null) {
            active.close();
        }
    }

    private Worker buildWorker() {
        return Worker.newBuilder()
                .channel(client.channel())
                .apiKey(client.apiKey())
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
}
