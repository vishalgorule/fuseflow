package io.fuseflow.history.visibility;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;
import io.fuseflow.persistence.spi.model.VisibilityQuery;
import io.fuseflow.persistence.spi.model.VisibilityQuery.AttributeOp;
import io.fuseflow.persistence.spi.model.WorkflowStatus;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

class VisibilityQueryParserTest {

    @Test
    void parsesAndSeparatedBuiltInAndSearchAttributeClauses() {
        VisibilityQuery query =
                VisibilityQueryParser.parse(
                        "ExecutionStatus = 'COMPLETED' AND WorkflowType = 'OrderWorkflow'"
                                + " AND StartTime >= '2026-01-01T00:00:00Z' AND Amount > 100",
                        Map.of("Amount", SearchAttributeType.INT));

        assertTrue(query.statuses().contains(WorkflowStatus.COMPLETED));
        assertEquals("OrderWorkflow", query.workflowType());
        assertEquals(Instant.parse("2026-01-01T00:00:00Z"), query.startTimeFrom());
        assertEquals(1, query.attributes().size());
        VisibilityQuery.AttributePredicate predicate = query.attributes().get(0);
        assertEquals("Amount", predicate.name());
        assertEquals(AttributeOp.GT, predicate.op());
        assertEquals(100.0, predicate.value().numberValue());
    }

    @Test
    void returnsAllForBlankQuery() {
        VisibilityQuery query = VisibilityQueryParser.parse("  ", Map.of());
        assertEquals(VisibilityQuery.all(), query);
    }

    @Test
    void rejectsOrAndUnknownSearchAttribute() {
        HistoryException or =
                assertThrows(
                        HistoryException.class,
                        () ->
                                VisibilityQueryParser.parse(
                                        "WorkflowId = 'a' OR WorkflowId = 'b'", Map.of()));
        assertEquals(Code.INVALID_ARGUMENT, or.code());

        HistoryException unknown =
                assertThrows(
                        HistoryException.class,
                        () -> VisibilityQueryParser.parse("UnknownAttribute = 'x'", Map.of()));
        assertEquals(Code.INVALID_ARGUMENT, unknown.code());
    }
}
