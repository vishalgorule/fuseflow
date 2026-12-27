package io.fuseflow.api.auth;

import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.ClusterMetadata;
import io.fuseflow.persistence.spi.model.ServiceNode;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Cluster status endpoint for operators.
 */
@RestController
@RequestMapping("/v1/admin/cluster")
public class ClusterAdminController {

    private final MetadataStore metadataStore;
    private final Clock clock;

    public ClusterAdminController(MetadataStore metadataStore, Clock clock) {
        this.metadataStore = metadataStore;
        this.clock = clock;
    }

    @GetMapping
    public Map<String, Object> describe() {
        ClusterMetadata metadata = metadataStore.getClusterMetadata();
        Instant liveAfter = clock.instant().minusSeconds(60);
        List<ServiceNode> nodes = metadataStore.listLiveNodes(liveAfter);
        List<Map<String, Object>> nodeViews = nodes.stream().map(ClusterAdminController::nodeView).toList();
        long historyNodes =
                nodes.stream().filter(node -> node.role() == ServiceNode.NodeRole.HISTORY).count();
        long matchingNodes =
                nodes.stream().filter(node -> node.role() == ServiceNode.NodeRole.MATCHING).count();
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("shardCount", metadata == null ? 0 : metadata.shardCount());
        response.put("ringVersion", metadata == null ? 0 : metadata.ringVersion());
        response.put("nodes", nodeViews);
        response.put("historyNodes", historyNodes);
        response.put("matchingNodes", matchingNodes);
        response.put("storeBackend", "postgres");
        return response;
    }

    private static Map<String, Object> nodeView(ServiceNode node) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("nodeId", node.nodeId());
        view.put("role", node.role().name());
        view.put("address", node.address());
        view.put("heartbeatAt", node.heartbeatAt());
        return view;
    }
}
