package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Opaque task token carried by workflow task and activity task poll responses.
 */
record TaskToken(
        String kind,
        UUID namespaceId,
        String workflowId,
        UUID runId,
        long scheduledEventId,
        long startedEventId,
        int attempt,
        String activityId,
        UUID matchingTaskId,
        String queueName,
        String partitionKey) {

    static final String KIND_WORKFLOW_TASK = "WORKFLOW_TASK";
    static final String KIND_ACTIVITY_TASK = "ACTIVITY_TASK";

    String encode() {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(HistoryFields.KIND, kind);
        data.put(HistoryFields.NAMESPACE_ID, namespaceId.toString());
        data.put(HistoryFields.WORKFLOW_ID, workflowId);
        data.put(HistoryFields.RUN_ID, runId.toString());
        data.put(HistoryFields.SCHEDULED_EVENT_ID, scheduledEventId);
        data.put(HistoryFields.STARTED_EVENT_ID, startedEventId);
        data.put(HistoryFields.ATTEMPT, attempt);
        data.put(HistoryFields.ACTIVITY_ID, activityId);
        data.put(HistoryFields.MATCHING_TASK_ID, matchingTaskId.toString());
        data.put(HistoryFields.QUEUE_NAME, queueName);
        data.put(HistoryFields.PARTITION_KEY, partitionKey);
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(Json.write(data).getBytes(StandardCharsets.UTF_8));
    }

    static TaskToken decode(String token) {
        if (token == null || token.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Task token is required");
        }
        try {
            byte[] bytes = Base64.getUrlDecoder().decode(token);
            Map<String, Object> data = Json.readMap(new String(bytes, StandardCharsets.UTF_8));
            return new TaskToken(
                    Json.requiredString(data, HistoryFields.KIND),
                    UUID.fromString(Json.requiredString(data, HistoryFields.NAMESPACE_ID)),
                    Json.requiredString(data, HistoryFields.WORKFLOW_ID),
                    UUID.fromString(Json.requiredString(data, HistoryFields.RUN_ID)),
                    Json.longValue(data, HistoryFields.SCHEDULED_EVENT_ID, 0),
                    Json.longValue(data, HistoryFields.STARTED_EVENT_ID, 0),
                    Json.intValue(data, HistoryFields.ATTEMPT, 0),
                    Json.string(data, HistoryFields.ACTIVITY_ID),
                    UUID.fromString(Json.requiredString(data, HistoryFields.MATCHING_TASK_ID)),
                    Json.requiredString(data, HistoryFields.QUEUE_NAME),
                    Json.requiredString(data, HistoryFields.PARTITION_KEY));
        } catch (HistoryException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid task token");
        }
    }
}
