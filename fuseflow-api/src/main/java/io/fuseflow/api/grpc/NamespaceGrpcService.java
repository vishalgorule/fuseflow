package io.fuseflow.api.grpc;

import io.fuseflow.api.namespace.NamespaceService;
import io.fuseflow.api.service.SearchAttributeService;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.spi.model.SearchAttribute;

import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

/**
 * gRPC OperatorService adapter. Namespace and search attribute rules live in the shared service
 * layer.
 */
@Service
public class NamespaceGrpcService
        extends io.fuseflow.api.v1.OperatorServiceGrpc.OperatorServiceImplBase {

    private final NamespaceService namespaceService;
    private final SearchAttributeService searchAttributeService;

    public NamespaceGrpcService(
            NamespaceService namespaceService,
            SearchAttributeService searchAttributeService) {
        this.namespaceService = namespaceService;
        this.searchAttributeService = searchAttributeService;
    }

    @Override
    public void registerNamespace(
            io.fuseflow.api.v1.RegisterNamespaceRequest request,
            StreamObserver<io.fuseflow.api.v1.RegisterNamespaceResponse> responseObserver) {
        try {
            Namespace created =
                    namespaceService.create(
                            new NamespaceService.CreateCommand(
                                    request.getName(),
                                    request.hasDescription() ? request.getDescription() : null,
                                    request.hasOwnerEmail() ? request.getOwnerEmail() : null,
                                    request.hasRetentionDays() ? request.getRetentionDays() : null,
                                    request.hasApiRateLimitRps()
                                            ? request.getApiRateLimitRps()
                                            : null,
                                    request.hasTaskQueueRateLimitOps()
                                            ? request.getTaskQueueRateLimitOps()
                                            : null,
                                    request.hasHistoryArchival()
                                            ? request.getHistoryArchival()
                                            : null,
                                    request.hasVisibilityArchival()
                                            ? request.getVisibilityArchival()
                                            : null,
                                    request.hasArchivalUri() ? request.getArchivalUri() : null));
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
            Namespace namespace = namespaceService.get(request.getName());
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
            for (Namespace namespace : namespaceService.list()) {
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
            Namespace updated =
                    namespaceService.update(
                            request.getName(),
                            new NamespaceService.UpdateCommand(
                                    request.hasDescription() ? request.getDescription() : null,
                                    request.hasOwnerEmail() ? request.getOwnerEmail() : null,
                                    request.hasRetentionDays()
                                            ? request.getRetentionDays()
                                            : null,
                                    request.hasApiRateLimitRps()
                                            ? request.getApiRateLimitRps()
                                            : null,
                                    request.hasTaskQueueRateLimitOps()
                                            ? request.getTaskQueueRateLimitOps()
                                            : null,
                                    request.hasHistoryArchival()
                                            ? request.getHistoryArchival()
                                            : null,
                                    request.hasVisibilityArchival()
                                            ? request.getVisibilityArchival()
                                            : null,
                                    request.hasArchivalUri() ? request.getArchivalUri() : null));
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
            Namespace updated = namespaceService.deprecate(request.getName());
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

    @Override
    public void addSearchAttributes(
            io.fuseflow.api.v1.AddSearchAttributesRequest request,
            StreamObserver<io.fuseflow.api.v1.AddSearchAttributesResponse> responseObserver) {
        try {
            for (io.fuseflow.api.v1.SearchAttributeDefinition definition :
                    request.getAttributesList()) {
                searchAttributeService.register(
                        null, definition.getName().trim(), definition.getType());
            }
            io.fuseflow.api.v1.AddSearchAttributesResponse.Builder response =
                    io.fuseflow.api.v1.AddSearchAttributesResponse.newBuilder();
            for (SearchAttribute attribute : searchAttributeService.list(null)) {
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
            for (SearchAttribute attribute : searchAttributeService.list(null)) {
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
            searchAttributeService.remove(null, request.getName());
            responseObserver.onNext(
                    io.fuseflow.api.v1.RemoveSearchAttributesResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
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

    private static io.fuseflow.api.v1.SearchAttributeDefinition toProto(SearchAttribute attribute) {
        return io.fuseflow.api.v1.SearchAttributeDefinition.newBuilder()
                .setName(attribute.name())
                .setType(attribute.type().wireName())
                .setCreatedAt(GrpcSupport.timestamp(attribute.createdAt()))
                .build();
    }
}
