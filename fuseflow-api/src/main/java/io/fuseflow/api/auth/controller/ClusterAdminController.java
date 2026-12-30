package io.fuseflow.api.auth.controller;

import io.fuseflow.api.service.ClusterAdminService;
import io.fuseflow.persistence.routing.ShardPlanner;
import io.fuseflow.persistence.spi.model.ShardMove;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Cluster status and shard-group operations for operators.
 */
@RestController
@RequestMapping("/v1/admin/cluster")
public class ClusterAdminController {

    private final ClusterAdminService clusterAdminService;

    public ClusterAdminController(ClusterAdminService clusterAdminService) {
        this.clusterAdminService = clusterAdminService;
    }

    @GetMapping
    public ClusterAdminService.View describe() {
        return clusterAdminService.describe();
    }

    @PostMapping("/shard-groups")
    public ClusterAdminService.GroupView addShardGroup(@RequestBody Map<String, Object> body) {
        return clusterAdminService.addShardGroup(
                stringValue(body, "groupId"),
                stringValue(body, "endpoint"),
                intValue(body, "weight"));
    }

    @PostMapping("/plan-rebalance")
    public Map<String, Object> planRebalance() {
        ShardPlanner.PlanResult result = clusterAdminService.planRebalance();
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("ringVersion", result.ringVersion());
        response.put("shardCount", result.shardCount());
        response.put("movedShards", result.movedShards());
        response.put("moves", result.moves());
        return response;
    }

    @PostMapping("/moves")
    public List<ShardMove> startMove(@RequestBody(required = false) Map<String, Object> body) {
        Integer shardId = intValue(body, "shardId");
        int maxShards = intValue(body, "maxShards") == null ? 0 : intValue(body, "maxShards");
        boolean retryFailed = boolValue(body, "retryFailed");
        return clusterAdminService.startMove(shardId, maxShards, retryFailed);
    }

    @GetMapping("/moves")
    public List<ShardMove> listMoves() {
        return clusterAdminService.listShardMoves();
    }

    private static String stringValue(Map<String, Object> body, String key) {
        if (body == null) {
            return null;
        }
        Object value = body.get(key);
        return value instanceof String text ? text : null;
    }

    private static Integer intValue(Map<String, Object> body, String key) {
        if (body == null) {
            return null;
        }
        Object value = body.get(key);
        if (value instanceof Number number) {
            return number.intValue();
        }
        if (value instanceof String text && !text.isBlank()) {
            try {
                return Integer.parseInt(text.trim());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static boolean boolValue(Map<String, Object> body, String key) {
        if (body == null) {
            return false;
        }
        Object value = body.get(key);
        return value instanceof Boolean flag && flag;
    }
}
