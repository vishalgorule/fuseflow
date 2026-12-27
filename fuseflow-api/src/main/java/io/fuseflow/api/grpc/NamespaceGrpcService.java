package io.fuseflow.api.grpc;

import io.fuseflow.api.namespace.NamespaceService;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.visibility.SearchAttributes;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.Namespace.NamespaceStatus;

import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * gRPC OperatorService namespace calls. It uses the same metadata store operations as the REST
 * namespace controller.
 */
@Service
public class NamespaceGrpcService
        extends io.fuseflow.api.v1.OperatorServiceGrpc.OperatorServiceImplBase {

    private static final Pattern NAME_PATTERN =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,63}");

    private final MetadataStore metadataStore;
    private final VisibilityStore visibilityStore;
    private final NamespaceLookup namespaceLookup;
    private final NamespaceService namespaceService;
    private final Clock clock;

    public NamespaceGrpcService(
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            NamespaceLookup namespaceLookup,
            NamespaceService namespaceService,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.visibilityStore = visibilityStore;
        this.namespaceLookup = namespaceLookup;
        this.namespaceService = namespaceService;
        this.clock = clock;
    }

    @Override
    public void registerNamespace(
            io.fuseflow.api.v1.RegisterNamespaceRequest request,
            StreamObserver<io.fuseflow.api.v1.RegisterNamespaceResponse> responseObserver) {
        try {
            if (request == null
                    || request.getName() == null
                    || !NAME_PATTERN.matcher(request.getName()).matches()) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT,
                        "Namespace name must match [A-Za-z0-9][A-Za-z0-9_-]{0,63}");
            }
            int retentionDays =
                    request.hasRetentionDays() ? request.getRetentionDays() : 30;
            validateRetention(retentionDays);
            int apiRateLimit =
                    request.hasApiRateLimitRps() ? request.getApiRateLimitRps() : 0;
            int queueRateLimit =
                    request.hasTaskQueueRateLimitOps()
                            ? request.getTaskQueueRateLimitOps()
                            : 0;
            if (apiRateLimit < 0 || queueRateLimit < 0) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Rate limits must not be negative");
            }
            Instant now = clock.instant();
            Namespace namespace =
                    Namespace.builder()
                            .namespaceId(UUID.randomUUID())
                            .name(request.getName())
                            .status(NamespaceStatus.REGISTERED)
                            .description(request.hasDescription() ? request.getDescription() : null)
                            .ownerEmail(request.hasOwnerEmail() ? request.getOwnerEmail() : null)
                            .retentionDays(retentionDays)
                            .apiRateLimitRps(apiRateLimit)
                            .taskQueueRateLimitOps(queueRateLimit)
                            .historyArchival(
                                    request.hasHistoryArchival() && request.getHistoryArchival())
                            .visibilityArchival(
                                    request.hasVisibilityArchival()
                                            && request.getVisibilityArchival())
                            .archivalUri(
                                    request.hasArchivalUri() ? request.getArchivalUri() : null)
                            .version(0)
                            .createdAt(now)
                            .updatedAt(now)
                            .build();
            Namespace created = metadataStore.createNamespace(namespace);
            responseObserver.onNext(
                    io.fuseflow.api.v1.RegisterNamespaceResponse.newBuilder()
                            .setNamespace(toProto(created))
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void describeNamespace(
            io.fuseflow.api.v1.DescribeNamespaceRequest request,
            StreamObserver<io.fuseflow.api.v1.DescribeNamespaceResponse> responseObserver) {
        try {
            Namespace namespace = namespaceLookup.require(request.getName());
            responseObserver.onNext(
                    io.fuseflow.api.v1.DescribeNamespaceResponse.newBuilder()
                            .setNamespace(toProto(namespace))
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void listNamespaces(
            io.fuseflow.api.v1.ListNamespacesRequest request,
            StreamObserver<io.fuseflow.api.v1.ListNamespacesResponse> responseObserver) {
        try {
            List<io.fuseflow.api.v1.Namespace> namespaces = new ArrayList<>();
            for (Namespace namespace : metadataStore.listNamespaces()) {
                namespaces.add(toProto(namespace));
            }
            responseObserver.onNext(
                    io.fuseflow.api.v1.ListNamespacesResponse.newBuilder()
                            .addAllNamespaces(namespaces)
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void updateNamespace(
            io.fuseflow.api.v1.UpdateNamespaceRequest request,
            StreamObserver<io.fuseflow.api.v1.UpdateNamespaceResponse> responseObserver) {
        try {
            Namespace existing = namespaceLookup.require(request.getName());
            int retentionDays =
                    request.hasRetentionDays() ? request.getRetentionDays() : existing.retentionDays();
            validateRetention(retentionDays);
            int apiRateLimit =
                    request.hasApiRateLimitRps()
                            ? request.getApiRateLimitRps()
                            : existing.apiRateLimitRps();
            int queueRateLimit =
                    request.hasTaskQueueRateLimitOps()
                            ? request.getTaskQueueRateLimitOps()
                            : existing.taskQueueRateLimitOps();
            if (apiRateLimit < 0 || queueRateLimit < 0) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Rate limits must not be negative");
            }
            Namespace.Builder builder = copyBuilder(existing, clock.instant());
            if (request.hasDescription()) {
                builder.description(request.getDescription());
            }
            if (request.hasOwnerEmail()) {
                builder.ownerEmail(request.getOwnerEmail());
            }
            if (request.hasRetentionDays()) {
                builder.retentionDays(request.getRetentionDays());
            }
            if (request.hasApiRateLimitRps()) {
                builder.apiRateLimitRps(request.getApiRateLimitRps());
            }
            if (request.hasTaskQueueRateLimitOps()) {
                builder.taskQueueRateLimitOps(request.getTaskQueueRateLimitOps());
            }
            if (request.hasHistoryArchival()) {
                builder.historyArchival(request.getHistoryArchival());
            }
            if (request.hasVisibilityArchival()) {
                builder.visibilityArchival(request.getVisibilityArchival());
            }
            if (request.hasArchivalUri()) {
                builder.archivalUri(request.getArchivalUri());
            }
            Namespace updated = metadataStore.updateNamespace(builder.build(), existing.version());
            responseObserver.onNext(
                    io.fuseflow.api.v1.UpdateNamespaceResponse.newBuilder()
                            .setNamespace(toProto(updated))
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void deprecateNamespace(
            io.fuseflow.api.v1.DeprecateNamespaceRequest request,
            StreamObserver<io.fuseflow.api.v1.DeprecateNamespaceResponse> responseObserver) {
        try {
            Namespace existing = namespaceLookup.require(request.getName());
            Namespace updated =
                    metadataStore.updateNamespace(
                            copyBuilder(existing, clock.instant())
                                    .status(NamespaceStatus.DEPRECATED)
                                    .build(),
                            existing.version());
            responseObserver.onNext(
                    io.fuseflow.api.v1.DeprecateNamespaceResponse.newBuilder()
                            .setNamespace(toProto(updated))
                            .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void deleteNamespace(
            io.fuseflow.api.v1.DeleteNamespaceRequest request,
            StreamObserver<io.fuseflow.api.v1.DeleteNamespaceResponse> responseObserver) {
        try {
            namespaceService.delete(request.getName(), request.getForce());
            responseObserver.onNext(
                    io.fuseflow.api.v1.DeleteNamespaceResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    private static Namespace.Builder copyBuilder(Namespace existing, Instant updatedAt) {
        return Namespace.builder()
                .namespaceId(existing.namespaceId())
                .name(existing.name())
                .status(existing.status())
                .description(existing.description())
                .ownerEmail(existing.ownerEmail())
                .retentionDays(existing.retentionDays())
                .apiRateLimitRps(existing.apiRateLimitRps())
                .taskQueueRateLimitOps(existing.taskQueueRateLimitOps())
                .historyArchival(existing.historyArchival())
                .visibilityArchival(existing.visibilityArchival())
                .archivalUri(existing.archivalUri())
                .replicationConfigJson(existing.replicationConfigJson())
                .version(existing.version())
                .createdAt(existing.createdAt())
                .updatedAt(updatedAt);
    }

    private static void validateRetention(int retentionDays) {
        if (retentionDays < 1 || retentionDays > 365) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "retentionDays must be in range 1..365");
        }
    }

    private static SearchAttributeType parseSearchAttributeType(String value) {
        if (value == null || value.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute type is required");
        }
        try {
            return SearchAttributeType.fromWire(value.trim());
        } catch (IllegalArgumentException ignored) {
            try {
                return SearchAttributeType.valueOf(value.trim().toUpperCase());
            } catch (IllegalArgumentException e) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Unknown search attribute type: " + value);
            }
        }
    }

    private static io.fuseflow.api.v1.Namespace toProto(Namespace namespace) {
        io.fuseflow.api.v1.Namespace.Builder builder =
                io.fuseflow.api.v1.Namespace.newBuilder()
                        .setNamespaceId(namespace.namespaceId().toString())
                        .setName(namespace.name())
                        .setStatus(namespace.status().name())
                        .setRetentionDays(namespace.retentionDays())
                        .setApiRateLimitRps(namespace.apiRateLimitRps())
                        .setTaskQueueRateLimitOps(namespace.taskQueueRateLimitOps())
                        .setHistoryArchival(namespace.historyArchival())
                        .setVisibilityArchival(namespace.visibilityArchival())
                        .setVersion(namespace.version())
                        .setCreatedAt(GrpcSupport.timestamp(namespace.createdAt()))
                        .setUpdatedAt(GrpcSupport.timestamp(namespace.updatedAt()));
        if (namespace.description() != null) {
            builder.setDescription(namespace.description());
        }
        if (namespace.ownerEmail() != null) {
            builder.setOwnerEmail(namespace.ownerEmail());
        }
        if (namespace.archivalUri() != null) {
            builder.setArchivalUri(namespace.archivalUri());
        }
        return builder.build();
    }

    @Override
    public void addSearchAttributes(
            io.fuseflow.api.v1.AddSearchAttributesRequest request,
            StreamObserver<io.fuseflow.api.v1.AddSearchAttributesResponse> responseObserver) {
        try {
            if (request.getAttributesCount() == 0) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "At least one search attribute is required");
            }
            for (io.fuseflow.api.v1.SearchAttributeDefinition definition :
                    request.getAttributesList()) {
                SearchAttributeType type = parseSearchAttributeType(definition.getType());
                SearchAttributes.validateRegistration(definition.getName(), type);
                metadataStore.registerSearchAttribute(
                        new SearchAttribute(definition.getName().trim(), type, clock.instant()));
            }
            io.fuseflow.api.v1.AddSearchAttributesResponse.Builder response =
                    io.fuseflow.api.v1.AddSearchAttributesResponse.newBuilder();
            for (SearchAttribute attribute : metadataStore.listSearchAttributes()) {
                response.addAttributes(toProto(attribute));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void listSearchAttributes(
            io.fuseflow.api.v1.ListSearchAttributesRequest request,
            StreamObserver<io.fuseflow.api.v1.ListSearchAttributesResponse> responseObserver) {
        try {
            io.fuseflow.api.v1.ListSearchAttributesResponse.Builder response =
                    io.fuseflow.api.v1.ListSearchAttributesResponse.newBuilder();
            for (SearchAttribute attribute : metadataStore.listSearchAttributes()) {
                response.addAttributes(toProto(attribute));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void removeSearchAttributes(
            io.fuseflow.api.v1.RemoveSearchAttributesRequest request,
            StreamObserver<io.fuseflow.api.v1.RemoveSearchAttributesResponse> responseObserver) {
        try {
            String name = request.getName() == null ? "" : request.getName().trim();
            if (name.isEmpty()) {
                throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute name is required");
            }
            if (visibilityStore.isSearchAttributeInUse(name)) {
                throw new HistoryException(
                        Code.FAILED_PRECONDITION,
                        "Search attribute is in use by visibility records: " + name);
            }
            metadataStore.removeSearchAttribute(name);
            responseObserver.onNext(
                    io.fuseflow.api.v1.RemoveSearchAttributesResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    private static io.fuseflow.api.v1.SearchAttributeDefinition toProto(SearchAttribute attribute) {
        return io.fuseflow.api.v1.SearchAttributeDefinition.newBuilder()
                .setName(attribute.name())
                .setType(attribute.type().wireName())
                .setCreatedAt(GrpcSupport.timestamp(attribute.createdAt()))
                .build();
    }
}
