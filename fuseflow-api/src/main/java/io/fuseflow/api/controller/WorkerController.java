package io.fuseflow.api.controller;

import io.fuseflow.history.engine.HistoryEngine;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.history.model.PolledActivityTask;
import io.fuseflow.history.model.PolledWorkflowTask;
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
                        namespace.namespaceId(),
                        body.taskQueue(),
                        body.identity(),
                        Duration.ofMillis(pollTimeoutMs(body.timeoutMs())));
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
        engine.respondWorkflowTaskCompleted(body.taskToken(), commands, body.identity());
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
                        namespace.namespaceId(),
                        body.taskQueue(),
                        body.identity(),
                        Duration.ofMillis(pollTimeoutMs(body.timeoutMs())));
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

    private static void validatePoll(PollBody body) {
        if (body == null || body.taskQueue() == null || body.taskQueue().isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "taskQueue is required");
        }
    }

    private static long pollTimeoutMs(Long timeoutMs) {
        return timeoutMs == null ? 0 : Math.max(0, Math.min(timeoutMs, 20_000));
    }

    public record PollBody(String taskQueue, String identity, Long timeoutMs) {
    }

    public record CommandBody(String commandType, Map<String, Object> attributes) {
    }

    public record RespondWorkflowBody(
            String taskToken, String identity, List<CommandBody> commands) {
    }

    public record FailWorkflowBody(String taskToken, String cause, Object failure, String identity) {
    }

    public record CompleteActivityBody(String taskToken, Object result) {
    }

    public record FailActivityBody(String taskToken, Object failure, String identity) {
    }
}
