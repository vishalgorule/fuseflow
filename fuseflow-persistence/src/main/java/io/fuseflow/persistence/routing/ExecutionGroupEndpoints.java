package io.fuseflow.persistence.routing;

import java.util.ArrayList;
import java.util.List;

/**
 * Parses the configured execution shard group endpoints. The value is a comma-separated list of
 * {@code groupId=jdbcUrl} entries (or plain URLs, which get ids {@code exec-1}, {@code exec-2},
 * ...). An empty value keeps the single default group that shares the primary metadata database.
 */
public final class ExecutionGroupEndpoints {

    public record GroupEndpoint(String groupId, String jdbcUrl) {
    }

    private ExecutionGroupEndpoints() {
    }

    public static List<GroupEndpoint> parse(
            String spec, String defaultGroupId, String defaultUrl) {
        String safeDefaultId =
                defaultGroupId == null || defaultGroupId.isBlank() ? "exec-1" : defaultGroupId.trim();
        if (spec == null || spec.isBlank()) {
            return List.of(new GroupEndpoint(safeDefaultId, defaultUrl));
        }
        List<GroupEndpoint> result = new ArrayList<>();
        String[] parts = spec.split(",");
        int index = 0;
        for (String part : parts) {
            String token = part.trim();
            if (token.isEmpty()) {
                continue;
            }
            index++;
            int equals = token.indexOf('=');
            String groupId;
            String url;
            if (equals > 0) {
                groupId = token.substring(0, equals).trim();
                url = token.substring(equals + 1).trim();
            } else {
                groupId = "exec-" + index;
                url = token;
            }
            if (groupId.isEmpty() || url.isEmpty()) {
                throw new IllegalArgumentException("Invalid execution group endpoint: " + token);
            }
            result.add(new GroupEndpoint(groupId, url));
        }
        if (result.isEmpty()) {
            return List.of(new GroupEndpoint(safeDefaultId, defaultUrl));
        }
        return List.copyOf(result);
    }
}
