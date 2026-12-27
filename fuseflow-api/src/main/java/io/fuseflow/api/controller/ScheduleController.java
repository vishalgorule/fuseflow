package io.fuseflow.api.controller;

import io.fuseflow.api.schedule.ScheduleManager;
import io.fuseflow.history.json.Json;
import io.fuseflow.persistence.spi.model.Schedule;
import io.fuseflow.persistence.spi.model.ScheduleRun;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Schedule REST API for a namespace.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/schedules")
public class ScheduleController {

    private final ScheduleManager scheduleManager;

    public ScheduleController(ScheduleManager scheduleManager) {
        this.scheduleManager = scheduleManager;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> create(
            @PathVariable String ns, @RequestBody CreateScheduleBody body) {
        ScheduleManager.ScheduleView view =
                scheduleManager.create(
                        ns,
                        body == null ? null : body.scheduleId(),
                        body == null ? null : body.spec(),
                        body == null ? null : body.action(),
                        body == null ? null : body.overlapPolicy(),
                        body == null ? null : body.catchUpWindowMs(),
                        body == null ? null : body.jitterMs(),
                        body == null ? null : body.paused());
        return ResponseEntity.status(HttpStatus.CREATED).body(toMap(view));
    }

    @GetMapping
    public List<Map<String, Object>> list(@PathVariable String ns) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Schedule schedule : scheduleManager.list(ns)) {
            result.add(toMap(new ScheduleManager.ScheduleView(schedule, List.of())));
        }
        return result;
    }

    @GetMapping("/{scheduleId}")
    public Map<String, Object> describe(
            @PathVariable String ns,
            @PathVariable String scheduleId,
            @RequestParam(required = false) Integer runLimit) {
        return toMap(
                scheduleManager.describe(
                        ns, scheduleId, runLimit == null ? 0 : runLimit));
    }

    @PatchMapping("/{scheduleId}")
    public Map<String, Object> patch(
            @PathVariable String ns,
            @PathVariable String scheduleId,
            @RequestBody PatchScheduleBody body) {
        Schedule schedule =
                scheduleManager.patch(
                        ns,
                        scheduleId,
                        body == null ? null : body.spec(),
                        body == null ? null : body.action(),
                        body == null ? null : body.overlapPolicy(),
                        body == null ? null : body.catchUpWindowMs(),
                        body == null ? null : body.jitterMs(),
                        body == null ? null : body.expectedVersion());
        return toMap(new ScheduleManager.ScheduleView(schedule, List.of()));
    }

    @PostMapping("/{scheduleId}/pause")
    public Map<String, Object> pause(
            @PathVariable String ns, @PathVariable String scheduleId) {
        return toMap(
                new ScheduleManager.ScheduleView(
                        scheduleManager.pause(ns, scheduleId), List.of()));
    }

    @PostMapping("/{scheduleId}/unpause")
    public Map<String, Object> unpause(
            @PathVariable String ns, @PathVariable String scheduleId) {
        return toMap(
                new ScheduleManager.ScheduleView(
                        scheduleManager.unpause(ns, scheduleId), List.of()));
    }

    @PostMapping("/{scheduleId}/trigger")
    public Map<String, Object> trigger(
            @PathVariable String ns,
            @PathVariable String scheduleId,
            @RequestBody(required = false) TriggerBody body) {
        Instant fireTime =
                body != null && body.fireTime() != null
                        ? parseInstant(body.fireTime())
                        : null;
        ScheduleManager.TriggerResult result =
                scheduleManager.trigger(
                        ns,
                        scheduleId,
                        body == null ? null : body.triggerId(),
                        fireTime);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("workflowId", result.workflowId());
        response.put("runId", result.runId());
        response.put("outcome", result.outcome());
        return response;
    }

    @PostMapping("/{scheduleId}/backfill")
    public Map<String, Object> backfill(
            @PathVariable String ns,
            @PathVariable String scheduleId,
            @RequestBody BackfillBody body) {
        Instant start = body == null ? null : parseInstant(body.startTime());
        Instant end = body == null ? null : parseInstant(body.endTime());
        ScheduleManager.BackfillResult result =
                scheduleManager.backfill(
                        ns, scheduleId, start, end, body == null ? null : body.maxFires());
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("scheduled", result.scheduled());
        response.put("started", result.started());
        response.put("skipped", result.skipped());
        return response;
    }

    @DeleteMapping("/{scheduleId}")
    public ResponseEntity<Void> delete(
            @PathVariable String ns, @PathVariable String scheduleId) {
        scheduleManager.delete(ns, scheduleId);
        return ResponseEntity.noContent().build();
    }

    private static Instant parseInstant(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(value.trim());
        } catch (RuntimeException e) {
            throw new io.fuseflow.history.error.HistoryException(
                    io.fuseflow.history.error.HistoryException.Code.INVALID_ARGUMENT,
                    "Invalid timestamp: " + value);
        }
    }

    static Map<String, Object> toMap(ScheduleManager.ScheduleView view) {
        Schedule schedule = view.schedule();
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("scheduleId", schedule.scheduleId());
        map.put("spec", Json.readValue(schedule.specJson()));
        map.put("action", Json.readValue(schedule.actionJson()));
        map.put("overlapPolicy", schedule.overlapPolicy());
        map.put("catchUpWindowMs", schedule.catchUpWindowMs());
        map.put("jitterMs", schedule.jitterMs());
        map.put("paused", schedule.paused());
        map.put("nextFireTime", schedule.nextFireTime());
        map.put("lastFireTime", schedule.lastFireTime());
        map.put("version", schedule.version());
        map.put("createdAt", schedule.createdAt());
        map.put("updatedAt", schedule.updatedAt());
        List<Map<String, Object>> runs = new ArrayList<>();
        for (ScheduleRun run : view.recentRuns()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("fireTime", run.fireTime());
            item.put("fireKey", run.fireKey());
            item.put("workflowId", run.workflowId());
            item.put("runId", run.runId());
            item.put("outcome", run.outcome());
            item.put("message", run.message());
            item.put("createdAt", run.createdAt());
            runs.add(item);
        }
        map.put("recentRuns", runs);
        return map;
    }

    public record CreateScheduleBody(
            String scheduleId,
            Map<String, Object> spec,
            Map<String, Object> action,
            String overlapPolicy,
            Long catchUpWindowMs,
            Long jitterMs,
            Boolean paused) {
    }

    public record PatchScheduleBody(
            Map<String, Object> spec,
            Map<String, Object> action,
            String overlapPolicy,
            Long catchUpWindowMs,
            Long jitterMs,
            Long expectedVersion) {
    }

    public record TriggerBody(String triggerId, String fireTime) {
    }

    public record BackfillBody(String startTime, String endTime, Integer maxFires) {
    }
}
