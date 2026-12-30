package io.fuseflow.api.controller;

import io.fuseflow.api.commands.WorkerCommands;
import io.fuseflow.api.service.WorkerService;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.WorkflowCommand;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Worker REST endpoints. They share the service layer with gRPC worker calls.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/worker")
public class WorkerController {

    private final WorkerService workerService;

    public WorkerController(WorkerService workerService) {
        this.workerService = workerService;
    }

    @PostMapping("/workflow-tasks/poll")
    public ResponseEntity<PolledWorkflowTask> pollWorkflowTask(
            @PathVariable("ns") String ns, @RequestBody PollBody body) {
        Optional<PolledWorkflowTask> task =
                workerService.pollWorkflowTask(ns, toPollWorkflow(body));
        return task.map(ResponseEntity::ok).orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/workflow-tasks/respond")
    public Map<String, Object> respondWorkflowTask(
            @PathVariable("ns") String ns, @RequestBody RespondWorkflowBody body) {
        workerService.respondWorkflowTaskCompleted(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.RespondWorkflow(
                                body.taskToken(),
                                body.identity(),
                                commands(body.commands()),
                                stickyAttributes(body.stickyAttributes())));
        return Map.of();
    }

    @PostMapping("/workflow-tasks/respond-query")
    public Map<String, Object> respondQueryTask(
            @PathVariable("ns") String ns, @RequestBody RespondQueryBody body) {
        workerService.respondQueryTaskCompleted(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.RespondQuery(
                                body.queryId(), body.result(), body.failure()));
        return Map.of();
    }

    @PostMapping("/workflow-tasks/fail")
    public Map<String, Object> failWorkflowTask(
            @PathVariable("ns") String ns, @RequestBody FailWorkflowBody body) {
        workerService.respondWorkflowTaskFailed(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.FailWorkflow(
                                body.taskToken(), body.cause(), body.failure(), body.identity()));
        return Map.of();
    }

    @PostMapping("/activity-tasks/poll")
    public ResponseEntity<PolledActivityTask> pollActivityTask(
            @PathVariable("ns") String ns, @RequestBody PollBody body) {
        Optional<PolledActivityTask> task =
                workerService.pollActivityTask(
                        ns,
                        body == null
                                ? null
                                : new WorkerCommands.PollActivity(
                                        body.taskQueue(),
                                        body.identity(),
                                        body.timeoutMs(),
                                        body.partition(),
                                        body.buildId()));
        return task.map(ResponseEntity::ok).orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/activity-tasks/complete")
    public Map<String, Object> completeActivityTask(
            @PathVariable("ns") String ns, @RequestBody CompleteActivityBody body) {
        workerService.respondActivityTaskCompleted(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.CompleteActivity(body.taskToken(), body.result()));
        return Map.of();
    }

    @PostMapping("/activity-tasks/fail")
    public Map<String, Object> failActivityTask(
            @PathVariable("ns") String ns, @RequestBody FailActivityBody body) {
        workerService.respondActivityTaskFailed(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.FailActivity(
                                body.taskToken(), body.failure(), body.identity()));
        return Map.of();
    }

    @PostMapping("/activity-tasks/cancel")
    public Map<String, Object> cancelActivityTask(
            @PathVariable("ns") String ns, @RequestBody CancelActivityBody body) {
        workerService.respondActivityTaskCanceled(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.CancelActivity(
                                body.taskToken(), body.details(), body.identity()));
        return Map.of();
    }

    @PostMapping("/activity-tasks/heartbeat")
    public Map<String, Object> heartbeatActivityTask(
            @PathVariable("ns") String ns, @RequestBody HeartbeatBody body) {
        boolean cancelRequested =
                workerService.recordActivityTaskHeartbeat(
                        ns,
                        body == null
                                ? null
                                : new WorkerCommands.Heartbeat(body.taskToken(), body.details()));
        return Map.of("cancelRequested", cancelRequested);
    }

    @PostMapping("/activity-tasks/complete-by-id")
    public Map<String, Object> completeActivityTaskById(
            @PathVariable("ns") String ns, @RequestBody CompleteActivityByIdBody body) {
        workerService.respondActivityTaskCompletedById(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.CompleteActivityById(
                                body.workflowId(), body.runId(), body.activityId(), body.result()));
        return Map.of();
    }

    @PostMapping("/activity-tasks/fail-by-id")
    public Map<String, Object> failActivityTaskById(
            @PathVariable("ns") String ns, @RequestBody FailActivityByIdBody body) {
        workerService.respondActivityTaskFailedById(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.FailActivityById(
                                body.workflowId(),
                                body.runId(),
                                body.activityId(),
                                body.failure(),
                                body.identity()));
        return Map.of();
    }

    @PostMapping("/activity-tasks/cancel-by-id")
    public Map<String, Object> cancelActivityTaskById(
            @PathVariable("ns") String ns, @RequestBody CancelActivityByIdBody body) {
        workerService.respondActivityTaskCanceledById(
                ns,
                body == null
                        ? null
                        : new WorkerCommands.CancelActivityById(
                                body.workflowId(),
                                body.runId(),
                                body.activityId(),
                                body.details(),
                                body.identity()));
        return Map.of();
    }

    private static WorkerCommands.PollWorkflow toPollWorkflow(PollBody body) {
        if (body == null) {
            return null;
        }
        return new WorkerCommands.PollWorkflow(
                body.taskQueue(),
                body.identity(),
                body.timeoutMs(),
                body.partition(),
                body.buildId(),
                stickyAttributes(body.stickyAttributes()),
                body.queryOnly());
    }

    private static StickyAttributes stickyAttributes(StickyBody body) {
        if (body == null) {
            return null;
        }
        return new StickyAttributes(
                body.taskQueue(),
                body.scheduleToStartTimeoutMs() == null
                        ? StickyAttributes.DEFAULT_SCHEDULE_TO_START_TIMEOUT_MS
                        : body.scheduleToStartTimeoutMs());
    }

    private static List<WorkflowCommand> commands(List<CommandBody> commands) {
        List<WorkflowCommand> result = new ArrayList<>();
        if (commands == null) {
            return result;
        }
        for (CommandBody command : commands) {
            result.add(
                    command == null
                            ? null
                            : WorkflowCommand.of(command.commandType(), command.attributes()));
        }
        return result;
    }

    public record PollBody(
            String taskQueue,
            String identity,
            Long timeoutMs,
            Integer partition,
            String buildId,
            StickyBody stickyAttributes,
            Boolean queryOnly) {

        public PollBody(String taskQueue, String identity, Long timeoutMs) {
            this(taskQueue, identity, timeoutMs, null, null, null, null);
        }
    }

    public record StickyBody(String taskQueue, Long scheduleToStartTimeoutMs) {
        public StickyBody {
            if (scheduleToStartTimeoutMs == null) {
                scheduleToStartTimeoutMs = 5_000L;
            }
        }

        public long scheduleToStartTimeoutMsOrZero() {
            return scheduleToStartTimeoutMs == null ? 0 : scheduleToStartTimeoutMs;
        }
    }

    public record CommandBody(String commandType, Map<String, Object> attributes) {
    }

    public record RespondQueryBody(String queryId, Object result, Object failure) {
    }

    public record RespondWorkflowBody(
            String taskToken,
            String identity,
            List<CommandBody> commands,
            StickyBody stickyAttributes) {

        public RespondWorkflowBody(
                String taskToken, String identity, List<CommandBody> commands) {
            this(taskToken, identity, commands, null);
        }
    }

    public record FailWorkflowBody(String taskToken, String cause, Object failure, String identity) {
    }

    public record CompleteActivityBody(String taskToken, Object result) {
    }

    public record FailActivityBody(String taskToken, Object failure, String identity) {
    }

    public record CancelActivityBody(String taskToken, Object details, String identity) {
    }

    public record HeartbeatBody(String taskToken, Object details) {
    }

    public record CompleteActivityByIdBody(
            String workflowId, UUID runId, String activityId, Object result) {
    }

    public record FailActivityByIdBody(
            String workflowId,
            UUID runId,
            String activityId,
            Object failure,
            String identity) {
    }

    public record CancelActivityByIdBody(
            String workflowId,
            UUID runId,
            String activityId,
            Object details,
            String identity) {
    }
}
