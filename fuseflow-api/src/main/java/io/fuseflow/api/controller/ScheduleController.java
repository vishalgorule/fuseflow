package io.fuseflow.api.controller;

import io.fuseflow.api.service.SchedulerService;
import io.fuseflow.contracts.json.Json;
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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Schedule REST API for a namespace. Business logic lives in {@link SchedulerService}.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/schedules")
public class ScheduleController {

    private final SchedulerService scheduleManager;

    public ScheduleController(SchedulerService scheduleManager) {
        this.scheduleManager = scheduleManager;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> create(
            @PathVariable("ns") String ns, @RequestBody CreateScheduleBody body) {
        SchedulerService.ScheduleView view =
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
    public List<Map<String, Object>> list(@PathVariable("ns") String ns) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Schedule schedule : scheduleManager.list(ns)) {
            result.add(toMap(new SchedulerService.ScheduleView(schedule, List.of())));
        }
        return result;
    }

    @GetMapping("/{scheduleId}")
    public Map<String, Object> describe(
            @PathVariable("ns") String ns,
            @PathVariable("scheduleId") String scheduleId,
            @RequestParam(value = "runLimit", required = false) Integer runLimit) {
        return toMap(
                scheduleManager.describe(
                        ns, scheduleId, runLimit == null ? 0 : runLimit));
    }

    @PatchMapping("/{scheduleId}")
    public Map<String, Object> patch(
            @PathVariable("ns") String ns,
            @PathVariable("scheduleId") String scheduleId,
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
        return toMap(new SchedulerService.ScheduleView(schedule, List.of()));
    }

    @PostMapping("/{scheduleId}/pause")
    public Map<String, Object> pause(
            @PathVariable("ns") String ns, @PathVariable("scheduleId") String scheduleId) {
        return toMap(
                new SchedulerService.ScheduleView(
                        scheduleManager.pause(ns, scheduleId), List.of()));
    }

    @PostMapping("/{scheduleId}/unpause")
    public Map<String, Object> unpause(
            @PathVariable("ns") String ns, @PathVariable("scheduleId") String scheduleId) {
        return toMap(
                new SchedulerService.ScheduleView(
                        scheduleManager.unpause(ns, scheduleId), List.of()));
    }

    @PostMapping("/{scheduleId}/trigger")
    public Map<String, Object> trigger(
            @PathVariable("ns") String ns,
            @PathVariable("scheduleId") String scheduleId,
            @RequestBody(required = false) TriggerBody body) {
        SchedulerService.TriggerResult result =
                scheduleManager.trigger(
                        ns,
                        scheduleId,
                        body == null ? null : body.triggerId(),
                        body == null ? null : body.fireTime());
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("workflowId", result.workflowId());
        response.put("runId", result.runId());
        response.put("outcome", result.outcome());
        return response;
    }

    @PostMapping("/{scheduleId}/backfill")
    public Map<String, Object> backfill(
            @PathVariable("ns") String ns,
            @PathVariable("scheduleId") String scheduleId,
            @RequestBody BackfillBody body) {
        SchedulerService.BackfillResult result =
                scheduleManager.backfill(
                        ns,
                        scheduleId,
                        body == null ? null : body.startTime(),
                        body == null ? null : body.endTime(),
                        body == null ? null : body.maxFires());
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("scheduled", result.scheduled());
        response.put("started", result.started());
        response.put("skipped", result.skipped());
        return response;
    }

    @DeleteMapping("/{scheduleId}")
    public ResponseEntity<Void> delete(
            @PathVariable("ns") String ns, @PathVariable("scheduleId") String scheduleId) {
        scheduleManager.delete(ns, scheduleId);
        return ResponseEntity.noContent().build();
    }

    static Map<String, Object> toMap(SchedulerService.ScheduleView view) {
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
