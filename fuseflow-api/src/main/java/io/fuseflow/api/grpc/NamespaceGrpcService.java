package io.fuseflow.api.grpc;

import io.fuseflow.api.auth.AuthEnforcer;
import io.fuseflow.api.auth.AuthService;
import io.fuseflow.api.commands.NamespaceCommands;
import io.fuseflow.api.service.ClusterAdminService;
import io.fuseflow.api.service.NamespaceService;
import io.fuseflow.api.service.SearchAttributeService;
import io.fuseflow.api.service.TaskQueueService;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;
import io.fuseflow.persistence.routing.ShardPlanner;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.ServiceNode;
import io.fuseflow.persistence.spi.model.ShardMove;
import io.fuseflow.persistence.spi.model.TaskQueueMetadata;

import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * gRPC OperatorService adapter. Namespace and search attribute rules live in the shared service
 * layer.
 */
@Service
public class NamespaceGrpcService
        extends io.fuseflow.api.v1.OperatorServiceGrpc.OperatorServiceImplBase {

    private final NamespaceService namespaceService;
    private final SearchAttributeService searchAttributeService;
    private final TaskQueueService taskQueueService;
    private final AuthService authService;
    private final AuthEnforcer authEnforcer;
    private final MetadataStore metadataStore;
    private final ClusterAdminService clusterAdminService;
    private final Clock clock;

    public NamespaceGrpcService(
            NamespaceService namespaceService,
            SearchAttributeService searchAttributeService,
            TaskQueueService taskQueueService,
            AuthService authService,
            AuthEnforcer authEnforcer,
            MetadataStore metadataStore,
            ClusterAdminService clusterAdminService,
            Clock clock) {
        this.namespaceService = namespaceService;
        this.searchAttributeService = searchAttributeService;
        this.taskQueueService = taskQueueService;
        this.authService = authService;
        this.authEnforcer = authEnforcer;
        this.metadataStore = metadataStore;
        this.clusterAdminService = clusterAdminService;
        this.clock = clock;
    }

    @Override
    public void registerNamespace(
            io.fuseflow.api.v1.RegisterNamespaceRequest request,
            StreamObserver<io.fuseflow.api.v1.RegisterNamespaceResponse> responseObserver) {
        try {
            authEnforcer.requireAdmin();
            Namespace created =
                    namespaceService.create(
                            new NamespaceCommands.Create(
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
            authEnforcer.requireAdmin();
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
            authEnforcer.requireAdmin();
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
            authEnforcer.requireAdmin();
            Namespace updated =
                    namespaceService.update(
                            request.getName(),
                            new NamespaceCommands.Update(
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
            authEnforcer.requireAdmin();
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
            authEnforcer.requireAdmin();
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
            authEnforcer.requireAdmin();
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
            authEnforcer.requireAdmin();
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
            authEnforcer.requireAdmin();
            searchAttributeService.remove(null, request.getName());
            responseObserver.onNext(
                    io.fuseflow.api.v1.RemoveSearchAttributesResponse.newBuilder().build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void getWorkerVersioningRules(
            io.fuseflow.api.v1.GetWorkerVersioningRulesRequest request,
            StreamObserver<io.fuseflow.api.v1.GetWorkerVersioningRulesResponse> responseObserver) {
        try {
            authEnforcer.requireRead(request.getNamespace());
            TaskQueueMetadata metadata =
                    taskQueueService.getVersioningRules(request.getNamespace(), request.getTaskQueue());
            io.fuseflow.api.v1.GetWorkerVersioningRulesResponse.Builder response =
                    io.fuseflow.api.v1.GetWorkerVersioningRulesResponse.newBuilder();
            if (metadata.versioningJson() != null) {
                response.setVersioningJson(metadata.versioningJson());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void updateWorkerVersioningRules(
            io.fuseflow.api.v1.UpdateWorkerVersioningRulesRequest request,
            StreamObserver<io.fuseflow.api.v1.UpdateWorkerVersioningRulesResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            String json = request.getVersioningJson();
            Map<String, Object> body;
            try {
                body = json == null || json.isBlank() ? null : Json.readMap(json);
            } catch (RuntimeException e) {
                throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid versioning rules JSON");
            }
            TaskQueueMetadata metadata =
                    taskQueueService.updateVersioningRules(
                            request.getNamespace(), request.getTaskQueue(), body);
            io.fuseflow.api.v1.UpdateWorkerVersioningRulesResponse.Builder response =
                    io.fuseflow.api.v1.UpdateWorkerVersioningRulesResponse.newBuilder();
            if (metadata.versioningJson() != null) {
                response.setVersioningJson(metadata.versioningJson());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void updateTaskQueueRateLimit(
            io.fuseflow.api.v1.UpdateTaskQueueRateLimitRequest request,
            StreamObserver<io.fuseflow.api.v1.UpdateTaskQueueRateLimitResponse> responseObserver) {
        try {
            authEnforcer.requireWrite(request.getNamespace());
            Map<String, Object> body = new LinkedHashMap<>();
            if (request.hasRateLimitOpsPerSec()) {
                body.put("rateLimitOpsPerSec", request.getRateLimitOpsPerSec());
            }
            TaskQueueMetadata metadata =
                    taskQueueService.updateRateLimit(
                            request.getNamespace(), request.getTaskQueue(), body);
            io.fuseflow.api.v1.UpdateTaskQueueRateLimitResponse.Builder response =
                    io.fuseflow.api.v1.UpdateTaskQueueRateLimitResponse.newBuilder();
            if (metadata.rateLimitOpsPerSec() != null) {
                response.setRateLimitOpsPerSec(metadata.rateLimitOpsPerSec());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void describeCluster(
            io.fuseflow.api.v1.DescribeClusterRequest request,
            StreamObserver<io.fuseflow.api.v1.DescribeClusterResponse> responseObserver) {
        try {
            authEnforcer.requireAdmin();
            ClusterAdminService.View view = clusterAdminService.describe();
            io.fuseflow.api.v1.DescribeClusterResponse.Builder response =
                    io.fuseflow.api.v1.DescribeClusterResponse.newBuilder()
                            .setShardCount(view.shardCount())
                            .setStoreBackend("postgres")
                            .setRingVersion(view.ringVersion());
            if (view.preset() != null && !view.preset().isBlank()) {
                response.setPreset(view.preset());
            }
            for (ServiceNode node :
                    metadataStore.listLiveNodes(clock.instant().minusSeconds(60))) {
                response.addNodes(
                        io.fuseflow.api.v1.ServiceNodeInfo.newBuilder()
                                .setNodeId(node.nodeId())
                                .setRole(node.role().name())
                                .setAddress(node.address())
                                .setHeartbeatAt(GrpcSupport.timestamp(node.heartbeatAt()))
                                .build());
            }
            for (ClusterAdminService.GroupView group : view.shardGroups()) {
                response.addShardGroups(toProto(group));
            }
            for (ClusterAdminService.MoveView move : view.shardMoves()) {
                response.addShardMoves(toProto(move));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void addShardGroup(
            io.fuseflow.api.v1.AddShardGroupRequest request,
            StreamObserver<io.fuseflow.api.v1.AddShardGroupResponse> responseObserver) {
        try {
            authEnforcer.requireAdmin();
            ClusterAdminService.GroupView added =
                    clusterAdminService.addShardGroup(
                            request.getGroupId(),
                            request.getEndpoint(),
                            request.hasWeight() ? request.getWeight() : null);
            io.fuseflow.api.v1.AddShardGroupResponse.Builder response =
                    io.fuseflow.api.v1.AddShardGroupResponse.newBuilder()
                            .setShardGroup(toProto(added));
            ClusterAdminService.View view = clusterAdminService.describe();
            response.setRingVersion(view.ringVersion());
            for (ClusterAdminService.GroupView group : view.shardGroups()) {
                response.addShardGroups(toProto(group));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void planRebalance(
            io.fuseflow.api.v1.PlanRebalanceRequest request,
            StreamObserver<io.fuseflow.api.v1.PlanRebalanceResponse> responseObserver) {
        try {
            authEnforcer.requireAdmin();
            ShardPlanner.PlanResult plan = clusterAdminService.planRebalance();
            io.fuseflow.api.v1.PlanRebalanceResponse.Builder response =
                    io.fuseflow.api.v1.PlanRebalanceResponse.newBuilder()
                            .setRingVersion(plan.ringVersion())
                            .setShardCount(plan.shardCount())
                            .setMovedShards(plan.movedShards());
            for (ShardMove move : plan.moves()) {
                response.addShardMoves(toProto(move));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void startMove(
            io.fuseflow.api.v1.StartMoveRequest request,
            StreamObserver<io.fuseflow.api.v1.StartMoveResponse> responseObserver) {
        try {
            authEnforcer.requireAdmin();
            List<ShardMove> moves =
                    clusterAdminService.startMove(
                            request.hasShardId() ? request.getShardId() : null,
                            request.getMaxShards(),
                            request.getRetryFailed());
            io.fuseflow.api.v1.StartMoveResponse.Builder response =
                    io.fuseflow.api.v1.StartMoveResponse.newBuilder();
            for (ShardMove move : moves) {
                response.addShardMoves(toProto(move));
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void createApiKey(
            io.fuseflow.api.v1.CreateApiKeyRequest request,
            StreamObserver<io.fuseflow.api.v1.CreateApiKeyResponse> responseObserver) {
        try {
            authEnforcer.requireAdmin();
            AuthService.CreatedApiKey created =
                    authService.createApiKey(request.getNamespace(), request.getScope());
            io.fuseflow.api.v1.CreateApiKeyResponse.Builder response =
                    io.fuseflow.api.v1.CreateApiKeyResponse.newBuilder()
                            .setKeyId(created.keyId().toString())
                            .setApiKey(created.apiKey())
                            .setScope(created.scope());
            if (created.namespace() != null) {
                response.setNamespace(created.namespace());
            }
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void revokeApiKey(
            io.fuseflow.api.v1.RevokeApiKeyRequest request,
            StreamObserver<io.fuseflow.api.v1.RevokeApiKeyResponse> responseObserver) {
        try {
            authEnforcer.requireAdmin();
            UUID keyId;
            try {
                keyId = UUID.fromString(request.getKeyId());
            } catch (IllegalArgumentException e) {
                throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid key ID");
            }
            authService.revokeApiKey(keyId);
            responseObserver.onNext(
                    io.fuseflow.api.v1.RevokeApiKeyResponse.newBuilder().build());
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

    private static io.fuseflow.api.v1.ShardGroupInfo toProto(
            ClusterAdminService.GroupView group) {
        return io.fuseflow.api.v1.ShardGroupInfo.newBuilder()
                .setGroupId(group.groupId())
                .setEndpoint(group.endpoint())
                .setWeight(group.weight())
                .setStatus(group.status())
                .setAddedAt(GrpcSupport.timestamp(group.addedAt()))
                .setShardCount(group.shardCount())
                .build();
    }

    private static io.fuseflow.api.v1.ShardMoveInfo toProto(ShardMove move) {
        io.fuseflow.api.v1.ShardMoveInfo.Builder builder =
                io.fuseflow.api.v1.ShardMoveInfo.newBuilder()
                        .setMoveId(move.moveId().toString())
                        .setShardId(move.shardId())
                        .setFromGroup(move.fromGroup())
                        .setToGroup(move.toGroup())
                        .setState(move.state().name())
                        .setStartedAt(GrpcSupport.timestamp(move.startedAt()))
                        .setAttempt(move.attempt());
        if (move.finishedAt() != null) {
            builder.setFinishedAt(GrpcSupport.timestamp(move.finishedAt()));
        }
        if (move.error() != null) {
            builder.setError(move.error());
        }
        return builder.build();
    }

    private static io.fuseflow.api.v1.ShardMoveInfo toProto(
            ClusterAdminService.MoveView move) {
        io.fuseflow.api.v1.ShardMoveInfo.Builder builder =
                io.fuseflow.api.v1.ShardMoveInfo.newBuilder()
                        .setMoveId(move.moveId())
                        .setShardId(move.shardId())
                        .setFromGroup(move.fromGroup())
                        .setToGroup(move.toGroup())
                        .setState(move.state())
                        .setStartedAt(GrpcSupport.timestamp(move.startedAt()))
                        .setAttempt(move.attempt());
        if (move.finishedAt() != null) {
            builder.setFinishedAt(GrpcSupport.timestamp(move.finishedAt()));
        }
        if (move.error() != null) {
            builder.setError(move.error());
        }
        return builder.build();
    }
}
