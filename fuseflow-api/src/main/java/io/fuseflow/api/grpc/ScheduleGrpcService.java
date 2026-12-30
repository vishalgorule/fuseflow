package io.fuseflow.api.grpc;

import io.fuseflow.api.auth.AuthEnforcer;
import io.fuseflow.api.service.NamespaceService;
import io.fuseflow.api.service.SchedulerService;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.Schedule;
import io.fuseflow.persistence.spi.model.ScheduleRun;

import com.google.protobuf.Timestamp;
import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * gRPC ScheduleService backed by the shared ScheduleManager.
 */
@Service
public class ScheduleGrpcService
        extends io.fuseflow.api.v1.ScheduleServiceGrpc.ScheduleServiceImplBase {

    private final SchedulerService scheduleManager;
    private final NamespaceService namespaceService;
    private final AuthEnforcer authEnforcer;

    public ScheduleGrpcService(
            SchedulerService scheduleManager,
            NamespaceService namespaceService,
            AuthEnforcer authEnforcer) {
        this.scheduleManager = scheduleManager;
        this.namespaceService = namespaceService;
        this.authEnforcer = authEnforcer;
    }

    @Override
    public void createSchedule(
            io.fuseflow.api.v1.CreateScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.ScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            SchedulerService.ScheduleView view =
                    scheduleManager.create(
                            request.getNamespace(),
                            request.getScheduleId(),
                            specToMap(request.getSpec()),
                            actionToMap(request.getAction()),
                            request.getOverlapPolicy(),
                            request.getCatchUpWindowMs() == 0
                                    ? null
                                    : request.getCatchUpWindowMs(),
                            request.getJitterMs() == 0 ? null : request.getJitterMs(),
                            request.getPaused());
            responseObserver.onNext(
                    io.fuseflow.api.v1.ScheduleResponse.newBuilder()
                            .setSchedule(toProto(view.schedule(), view.recentRuns()))
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void describeSchedule(
            io.fuseflow.api.v1.DescribeScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.DescribeScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireRead(request.getNamespace());
            SchedulerService.ScheduleView view =
                    scheduleManager.describe(
                            request.getNamespace(),
                            request.getScheduleId(),
                            request.getRunLimit());
            responseObserver.onNext(
                    io.fuseflow.api.v1.DescribeScheduleResponse.newBuilder()
                            .setSchedule(toProto(view.schedule(), view.recentRuns()))
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void listSchedules(
            io.fuseflow.api.v1.ListSchedulesRequest request,
            StreamObserver<io.fuseflow.api.v1.ListSchedulesResponse> responseObserver) {
        try {
            authEnforcer.requireRead(request.getNamespace());
            io.fuseflow.api.v1.ListSchedulesResponse.Builder response =
                    io.fuseflow.api.v1.ListSchedulesResponse.newBuilder();
            for (Schedule schedule : scheduleManager.list(request.getNamespace())) {
                response.addSchedules(toProto(schedule, List.of()));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void updateSchedule(
            io.fuseflow.api.v1.UpdateScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.ScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            Schedule schedule =
                    scheduleManager.update(
                            request.getNamespace(),
                            request.getScheduleId(),
                            request.hasSpec() ? specToMap(request.getSpec()) : null,
                            request.hasAction() ? actionToMap(request.getAction()) : null,
                            GrpcSupport.blankToNull(request.getOverlapPolicy()),
                            request.getCatchUpWindowMs() == 0
                                    ? null
                                    : request.getCatchUpWindowMs(),
                            request.getJitterMs() == 0 ? null : request.getJitterMs(),
                            request.getExpectedVersion() == 0
                                    ? null
                                    : request.getExpectedVersion());
            respondSchedule(responseObserver, schedule);
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void patchSchedule(
            io.fuseflow.api.v1.PatchScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.ScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            Schedule schedule =
                    scheduleManager.patch(
                            request.getNamespace(),
                            request.getScheduleId(),
                            request.hasSpec() ? specToMap(request.getSpec()) : null,
                            request.hasAction() ? actionToMap(request.getAction()) : null,
                            request.hasOverlapPolicy() ? request.getOverlapPolicy() : null,
                            request.hasCatchUpWindowMs()
                                    ? request.getCatchUpWindowMs()
                                    : null,
                            request.hasJitterMs() ? request.getJitterMs() : null,
                            request.getExpectedVersion() == 0
                                    ? null
                                    : request.getExpectedVersion());
            respondSchedule(responseObserver, schedule);
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void deleteSchedule(
            io.fuseflow.api.v1.DeleteScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.DeleteScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            scheduleManager.delete(request.getNamespace(), request.getScheduleId());
            responseObserver.onNext(
                    io.fuseflow.api.v1.DeleteScheduleResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void pauseSchedule(
            io.fuseflow.api.v1.PauseScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.ScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            respondSchedule(
                    responseObserver,
                    scheduleManager.pause(request.getNamespace(), request.getScheduleId()));
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void unpauseSchedule(
            io.fuseflow.api.v1.UnpauseScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.ScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            respondSchedule(
                    responseObserver,
                    scheduleManager.unpause(request.getNamespace(), request.getScheduleId()));
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void triggerSchedule(
            io.fuseflow.api.v1.TriggerScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.TriggerScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            Instant fireTime =
                    request.hasFireTime()
                            ? instant(request.getFireTime())
                            : null;
            SchedulerService.TriggerResult result =
                    scheduleManager.trigger(
                            request.getNamespace(),
                            request.getScheduleId(),
                            GrpcSupport.blankToNull(request.getTriggerId()),
                            fireTime);
            io.fuseflow.api.v1.TriggerScheduleResponse.Builder response =
                    io.fuseflow.api.v1.TriggerScheduleResponse.newBuilder()
                            .setOutcome(result.outcome() == null ? "" : result.outcome());
            if (result.workflowId() != null) {
                response.setWorkflowId(result.workflowId());
            }
            if (result.runId() != null) {
                response.setRunId(result.runId().toString());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void backfillSchedule(
            io.fuseflow.api.v1.BackfillScheduleRequest request,
            StreamObserver<io.fuseflow.api.v1.BackfillScheduleResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            SchedulerService.BackfillResult result =
                    scheduleManager.backfill(
                            request.getNamespace(),
                            request.getScheduleId(),
                            request.hasStartTime() ? instant(request.getStartTime()) : null,
                            request.hasEndTime() ? instant(request.getEndTime()) : null,
                            request.getMaxFires() == 0 ? null : request.getMaxFires());
            responseObserver.onNext(
                    io.fuseflow.api.v1.BackfillScheduleResponse.newBuilder()
                            .setScheduled(result.scheduled())
                            .setStarted(result.started())
                            .setSkipped(result.skipped())
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    private void respondSchedule(
            StreamObserver<io.fuseflow.api.v1.ScheduleResponse> responseObserver,
            Schedule schedule) {
        responseObserver.onNext(
                io.fuseflow.api.v1.ScheduleResponse.newBuilder()
                        .setSchedule(toProto(schedule, List.of()))
                        .build());
        responseObserver.onCompleted();
    }

    private static Map<String, Object> specToMap(io.fuseflow.api.v1.ScheduleSpec spec) {
        Map<String, Object> map = new LinkedHashMap<>();
        if (spec.getCron() != null && !spec.getCron().isBlank()) {
            map.put("cron", spec.getCron());
        }
        if (spec.hasIntervalSeconds()) {
            map.put("intervalSeconds", spec.getIntervalSeconds());
        }
        if (spec.getTimezone() != null && !spec.getTimezone().isBlank()) {
            map.put("timezone", spec.getTimezone());
        }
        if (spec.hasStartTime()) {
            map.put("startTime", instant(spec.getStartTime()).toString());
        }
        if (spec.hasEndTime()) {
            map.put("endTime", instant(spec.getEndTime()).toString());
        }
        return map;
    }

    private static Map<String, Object> actionToMap(io.fuseflow.api.v1.ScheduleAction action) {
        Map<String, Object> map = new LinkedHashMap<>();
        if (action.getNamespace() != null && !action.getNamespace().isBlank()) {
            map.put("namespace", action.getNamespace());
        }
        map.put("workflowType", action.getWorkflowType());
        map.put("taskQueue", action.getTaskQueue());
        if (action.getWorkflowId() != null && !action.getWorkflowId().isBlank()) {
            map.put("workflowId", action.getWorkflowId());
        }
        Object input = GrpcSupport.parseJsonBytes(action.getInput());
        if (input != null) {
            map.put("input", input);
        }
        if (action.getWorkflowExecutionTimeoutMs() > 0) {
            map.put("workflowExecutionTimeoutMs", action.getWorkflowExecutionTimeoutMs());
        }
        if (action.getWorkflowRunTimeoutMs() > 0) {
            map.put("workflowRunTimeoutMs", action.getWorkflowRunTimeoutMs());
        }
        if (action.getWorkflowTaskTimeoutMs() > 0) {
            map.put("workflowTaskTimeoutMs", action.getWorkflowTaskTimeoutMs());
        }
        if (action.getWorkflowIdReusePolicy() != null
                && !action.getWorkflowIdReusePolicy().isBlank()) {
            map.put("workflowIdReusePolicy", action.getWorkflowIdReusePolicy());
        }
        if (action.getWorkflowIdConflictPolicy() != null
                && !action.getWorkflowIdConflictPolicy().isBlank()) {
            map.put("workflowIdConflictPolicy", action.getWorkflowIdConflictPolicy());
        }
        return map;
    }

    private io.fuseflow.api.v1.Schedule toProto(
            Schedule schedule, List<ScheduleRun> runs) {
        Map<String, Object> spec = Json.readMap(schedule.specJson());
        Map<String, Object> action = Json.readMap(schedule.actionJson());
        io.fuseflow.api.v1.Schedule.Builder builder =
                io.fuseflow.api.v1.Schedule.newBuilder()
                        .setNamespace(scheduleNamespaceName(schedule))
                        .setScheduleId(schedule.scheduleId())
                        .setSpec(
                                io.fuseflow.api.v1.ScheduleSpec.newBuilder()
                                        .setCron(string(spec.get("cron")))
                                        .setTimezone(string(spec.get("timezone")))
                                        .build())
                        .setAction(
                                io.fuseflow.api.v1.ScheduleAction.newBuilder()
                                        .setNamespace(string(action.get("namespace")))
                                        .setWorkflowType(string(action.get("workflowType")))
                                        .setTaskQueue(string(action.get("taskQueue")))
                                        .setWorkflowId(string(action.get("workflowId")))
                                        .setInput(GrpcSupport.jsonBytes(action.get("input")))
                                        .setWorkflowExecutionTimeoutMs(
                                                longValue(action.get("workflowExecutionTimeoutMs")))
                                        .setWorkflowRunTimeoutMs(
                                                longValue(action.get("workflowRunTimeoutMs")))
                                        .setWorkflowTaskTimeoutMs(
                                                longValue(action.get("workflowTaskTimeoutMs")))
                                        .setWorkflowIdReusePolicy(
                                                string(action.get("workflowIdReusePolicy")))
                                        .setWorkflowIdConflictPolicy(
                                                string(action.get("workflowIdConflictPolicy")))
                                        .build())
                        .setOverlapPolicy(schedule.overlapPolicy())
                        .setCatchUpWindowMs(schedule.catchUpWindowMs())
                        .setJitterMs(schedule.jitterMs())
                        .setPaused(schedule.paused())
                        .setVersion(schedule.version())
                        .setCreatedAt(GrpcSupport.timestamp(schedule.createdAt()))
                        .setUpdatedAt(GrpcSupport.timestamp(schedule.updatedAt()));
        io.fuseflow.api.v1.ScheduleSpec.Builder specBuilder = builder.getSpec().toBuilder();
        if (hasValue(spec.get("intervalSeconds"))) {
            specBuilder.setIntervalSeconds(longValue(spec.get("intervalSeconds")));
        }
        Instant start = instantValue(spec.get("startTime"));
        if (start != null) {
            specBuilder.setStartTime(GrpcSupport.timestamp(start));
        }
        Instant end = instantValue(spec.get("endTime"));
        if (end != null) {
            specBuilder.setEndTime(GrpcSupport.timestamp(end));
        }
        builder.setSpec(specBuilder.build());
        if (schedule.nextFireTime() != null) {
            builder.setNextFireTime(GrpcSupport.timestamp(schedule.nextFireTime()));
        }
        if (schedule.lastFireTime() != null) {
            builder.setLastFireTime(GrpcSupport.timestamp(schedule.lastFireTime()));
        }
        for (ScheduleRun run : runs) {
            io.fuseflow.api.v1.ScheduleRun.Builder runBuilder =
                    io.fuseflow.api.v1.ScheduleRun.newBuilder()
                            .setFireTime(GrpcSupport.timestamp(run.fireTime()))
                            .setFireKey(run.fireKey())
                            .setOutcome(run.outcome() == null ? "" : run.outcome())
                            .setCreatedAt(GrpcSupport.timestamp(run.createdAt()));
            if (run.workflowId() != null) {
                runBuilder.setWorkflowId(run.workflowId());
            }
            if (run.runId() != null) {
                runBuilder.setRunId(run.runId().toString());
            }
            if (run.message() != null) {
                runBuilder.setMessage(run.message());
            }
            builder.addRecentRuns(runBuilder.build());
        }
        return builder.build();
    }

    private String scheduleNamespaceName(Schedule schedule) {
        Namespace namespace = namespaceService.getById(schedule.namespaceId());
        return namespace == null ? schedule.namespaceId().toString() : namespace.name();
    }

    private static String string(Object value) {
        return value == null ? "" : String.valueOf(value);
    }

    private static long longValue(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value == null) {
            return 0;
        }
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static boolean hasValue(Object value) {
        return value instanceof Number;
    }

    private static Instant instantValue(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return Instant.parse(String.valueOf(value));
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static Instant instant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

}
