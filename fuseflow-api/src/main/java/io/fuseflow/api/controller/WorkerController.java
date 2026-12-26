package io.fuseflow.api.controller;

import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.history.model.PollActivityTaskRequest;
import io.fuseflow.history.model.PollWorkflowTaskRequest;
import io.fuseflow.history.model.PolledActivityTask;
import io.fuseflow.history.model.PolledWorkflowTask;
import io.fuseflow.history.model.StickyAttributes;
import io.fuseflow.history.model.WorkflowCommand;
import io.fuseflow.persistence.spi.model.Namespace;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Temporary REST worker endpoints for M2. They call the same history core methods that the gRPC
 * WorkflowService poll/respond RPCs use in the next slice.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/worker")
public class WorkerController {

    private final NamespaceLookup namespaceLookup;
    private final HistoryEngine engine;

    public WorkerController(NamespaceLookup namespaceLookup, HistoryEngine engine) {
        this.namespaceLookup = namespaceLookup;
        this.engine = engine;
    }

    @PostMapping("/workflow-tasks/poll")
    public ResponseEntity<PolledWorkflowTask> pollWorkflowTask(
            @PathVariable String ns, @RequestBody PollBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        validatePoll(body);
        Optional<PolledWorkflowTask> task =
                engine.pollWorkflowTask(
                        new PollWorkflowTaskRequest(
                                namespace.namespaceId(),
                                body.taskQueue(),
                                body.partition(),
                                body.identity(),
                                body.buildId(),
                                stickyAttributes(body.stickyAttributes()),
                                Boolean.TRUE.equals(body.queryOnly()),
                                Duration.ofMillis(pollTimeoutMs(body.timeoutMs()))));
        return task.map(ResponseEntity::ok).orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/workflow-tasks/respond")
    public Map<String, Object> respondWorkflowTask(
            @PathVariable String ns, @RequestBody RespondWorkflowBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        List<WorkflowCommand> commands = new ArrayList<>();
        if (body.commands() != null) {
            for (CommandBody command : body.commands()) {
                if (command == null) {
                    throw new HistoryException(Code.INVALID_ARGUMENT, "Command must not be null");
                }
                commands.add(WorkflowCommand.of(command.commandType(), command.attributes()));
            }
        }
        engine.respondWorkflowTaskCompleted(
                body.taskToken(),
                commands,
                body.identity(),
                stickyAttributes(body.stickyAttributes()));
        return Map.of();
    }

    @PostMapping("/workflow-tasks/respond-query")
    public Map<String, Object> respondQueryTask(
            @PathVariable String ns, @RequestBody RespondQueryBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondQueryTaskCompleted(body.queryId(), body.result(), body.failure());
        return Map.of();
    }

    @PostMapping("/workflow-tasks/fail")
    public Map<String, Object> failWorkflowTask(
            @PathVariable String ns, @RequestBody FailWorkflowBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondWorkflowTaskFailed(
                body.taskToken(), body.cause(), body.failure(), body.identity());
        return Map.of();
    }

    @PostMapping("/activity-tasks/poll")
    public ResponseEntity<PolledActivityTask> pollActivityTask(
            @PathVariable String ns, @RequestBody PollBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        validatePoll(body);
        Optional<PolledActivityTask> task =
                engine.pollActivityTask(
                        new PollActivityTaskRequest(
                                namespace.namespaceId(),
                                body.taskQueue(),
                                body.partition(),
                                body.identity(),
                                body.buildId(),
                                Duration.ofMillis(pollTimeoutMs(body.timeoutMs()))));
        return task.map(ResponseEntity::ok).orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/activity-tasks/complete")
    public Map<String, Object> completeActivityTask(
            @PathVariable String ns, @RequestBody CompleteActivityBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondActivityTaskCompleted(body.taskToken(), body.result());
        return Map.of();
    }

    @PostMapping("/activity-tasks/fail")
    public Map<String, Object> failActivityTask(
            @PathVariable String ns, @RequestBody FailActivityBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondActivityTaskFailed(body.taskToken(), body.failure(), body.identity());
        return Map.of();
    }

    @PostMapping("/activity-tasks/cancel")
    public Map<String, Object> cancelActivityTask(
            @PathVariable String ns, @RequestBody CancelActivityBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondActivityTaskCanceled(body.taskToken(), body.details(), body.identity());
        return Map.of();
    }

    @PostMapping("/activity-tasks/heartbeat")
    public Map<String, Object> heartbeatActivityTask(
            @PathVariable String ns, @RequestBody HeartbeatBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        boolean cancelRequested =
                engine.recordActivityTaskHeartbeat(body.taskToken(), body.details());
        return Map.of("cancelRequested", cancelRequested);
    }

    @PostMapping("/activity-tasks/complete-by-id")
    public Map<String, Object> completeActivityTaskById(
            @PathVariable String ns, @RequestBody CompleteActivityByIdBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondActivityTaskCompletedById(
                namespace.namespaceId(),
                body.workflowId(),
                body.runId(),
                body.activityId(),
                body.result());
        return Map.of();
    }

    @PostMapping("/activity-tasks/fail-by-id")
    public Map<String, Object> failActivityTaskById(
            @PathVariable String ns, @RequestBody FailActivityByIdBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondActivityTaskFailedById(
                namespace.namespaceId(),
                body.workflowId(),
                body.runId(),
                body.activityId(),
                body.failure(),
                body.identity());
        return Map.of();
    }

    @PostMapping("/activity-tasks/cancel-by-id")
    public Map<String, Object> cancelActivityTaskById(
            @PathVariable String ns, @RequestBody CancelActivityByIdBody body) {
        Namespace namespace = namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Response body is required");
        }
        engine.respondActivityTaskCanceledById(
                namespace.namespaceId(),
                body.workflowId(),
                body.runId(),
                body.activityId(),
                body.details(),
                body.identity());
        return Map.of();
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

    private static void validatePoll(PollBody body) {
        if (body == null || body.taskQueue() == null || body.taskQueue().isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "taskQueue is required");
        }
    }

    private static long pollTimeoutMs(Long timeoutMs) {
        return timeoutMs == null ? 0 : Math.max(0, Math.min(timeoutMs, 20_000));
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
            String workflowId, java.util.UUID runId, String activityId, Object result) {
    }

    public record FailActivityByIdBody(
            String workflowId,
            java.util.UUID runId,
            String activityId,
            Object failure,
            String identity) {
    }

    public record CancelActivityByIdBody(
            String workflowId,
            java.util.UUID runId,
            String activityId,
            Object details,
            String identity) {
    }
}
