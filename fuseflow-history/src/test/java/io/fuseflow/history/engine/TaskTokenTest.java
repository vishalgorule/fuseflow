package io.fuseflow.history.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;

import org.junit.jupiter.api.Test;

import java.util.UUID;

class TaskTokenTest {

    @Test
    void encodesAndDecodesWorkflowAndActivityTokens() {
        UUID namespaceId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        UUID matchingTaskId = UUID.randomUUID();
        TaskToken workflow =
                new TaskToken(
                        TaskToken.KIND_WORKFLOW_TASK,
                        namespaceId,
                        "wf/1",
                        runId,
                        2,
                        3,
                        1,
                        null,
                        matchingTaskId,
                        "orders",
                        "normal:wf:0");
        assertEquals(workflow, TaskToken.decode(workflow.encode()));

        TaskToken activity =
                new TaskToken(
                        TaskToken.KIND_ACTIVITY_TASK,
                        namespaceId,
                        "wf/1",
                        runId,
                        4,
                        5,
                        2,
                        "act-1",
                        matchingTaskId,
                        "orders",
                        "normal:act:1");
        assertEquals(activity, TaskToken.decode(activity.encode()));
    }

    @Test
    void rejectsMissingAndInvalidTokens() {
        HistoryException missing =
                assertThrows(HistoryException.class, () -> TaskToken.decode(" "));
        assertEquals(Code.INVALID_ARGUMENT, missing.code());

        HistoryException invalid =
                assertThrows(HistoryException.class, () -> TaskToken.decode("not-a-token"));
        assertEquals(Code.INVALID_ARGUMENT, invalid.code());
    }
}
