package io.fuseflow.sdk.replay;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One command produced by workflow replay.
 */
public record ReplayCommand(String commandType, Map<String, Object> attributes) {

    public ReplayCommand {
        attributes =
                attributes == null
                        ? Map.of()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
    }
}
