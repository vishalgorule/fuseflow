package io.fuseflow.sdk.replay;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One history event in the replay model. The data map uses the event payload fields from the
 * history event contract.
 */
public record ReplayEvent(long eventId, String eventType, Map<String, Object> data) {

    public ReplayEvent {
        data = data == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(data));
    }

    public static ReplayEvent fromJson(long eventId, String eventType, String dataJson) {
        return new ReplayEvent(eventId, eventType, JsonSupport.readMap(dataJson));
    }
}
