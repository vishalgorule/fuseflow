package io.fuseflow.api.grpc;

import com.google.protobuf.ByteString;
import io.fuseflow.api.support.SystemNamespaces;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.contracts.rpc.InternalApiCalls;
import io.fuseflow.internal.v1.InternalApiServiceGrpc;
import io.fuseflow.internal.v1.InternalCallRequest;
import io.fuseflow.internal.v1.InternalCallResponse;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.ScheduleRun;

import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;

/**
 * Internal API gRPC endpoint for fuseflow-internal-worker. It owns system namespace creation and
 * schedule run/state metadata, so the worker stays stateless.
 */
@Service
public class InternalApiGrpcService extends InternalApiServiceGrpc.InternalApiServiceImplBase {

    private final MetadataStore metadataStore;
    private final Clock clock;

    public InternalApiGrpcService(MetadataStore metadataStore, Clock clock) {
        this.metadataStore = metadataStore;
        this.clock = clock;
    }

    @Override
    public void call(
            InternalCallRequest request, StreamObserver<InternalCallResponse> responseObserver) {
        try {
            Object result = dispatch(request);
            InternalCallResponse.Builder response = InternalCallResponse.newBuilder();
            if (result != null) {
                response.setPayload(ByteString.copyFromUtf8(Json.write(result)));
                response.setPresent(true);
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    private Object dispatch(InternalCallRequest request) {
        String operation = request.getOperation();
        String json = request.getPayload().toStringUtf8();
        return switch (operation) {
            case "ensureSystemNamespace" -> {
                Namespace namespace = SystemNamespaces.ensure(metadataStore, clock);
                yield new InternalApiCalls.NamespaceResult(
                        namespace.namespaceId().toString(), namespace.name());
            }
            case "scheduleExists" -> {
                InternalApiCalls.ScheduleRef call =
                        Json.read(json, InternalApiCalls.ScheduleRef.class);
                yield new InternalApiCalls.Exists(
                        metadataStore.getSchedule(call.namespaceId(), call.scheduleId()) != null);
            }
            case "getScheduleRun" -> {
                InternalApiCalls.ScheduleRunRef call =
                        Json.read(json, InternalApiCalls.ScheduleRunRef.class);
                ScheduleRun run =
                        metadataStore.getScheduleRun(
                                call.namespaceId(), call.scheduleId(), call.fireKey());
                yield run == null ? null : new InternalApiCalls.ScheduleRunPayload(run);
            }
            case "addScheduleRun" -> {
                InternalApiCalls.ScheduleRunPayload call =
                        Json.read(json, InternalApiCalls.ScheduleRunPayload.class);
                ScheduleRun run = Json.convert(call.run(), ScheduleRun.class);
                if (run == null) {
                    throw new HistoryException(Code.INVALID_ARGUMENT, "Schedule run is required");
                }
                if (metadataStore.getSchedule(run.namespaceId(), run.scheduleId()) != null) {
                    metadataStore.addScheduleRun(run);
                }
                yield null;
            }
            case "syncScheduleState" -> {
                InternalApiCalls.ScheduleStateSync call =
                        Json.read(json, InternalApiCalls.ScheduleStateSync.class);
                Instant lastFire = call.lastFireTime();
                Instant nextFire = call.nextFireTime();
                try {
                    metadataStore.updateScheduleState(
                            call.namespaceId(), call.scheduleId(), call.paused(), lastFire, nextFire);
                } catch (RuntimeException ignored) {
                    // Schedule may have been deleted while the workflow is winding down.
                }
                yield new InternalApiCalls.ScheduleStateResult(clock.millis());
            }
            default ->
                    throw new HistoryException(
                            Code.UNIMPLEMENTED, "Unknown internal API operation: " + operation);
        };
    }
}
